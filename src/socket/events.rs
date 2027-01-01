//! Typed socket delivery backed by the source event-consolidation algorithm.
mod projection;
mod upstream;
use super::{Error, Event};
use crate::event_buffer::{Batch, Buffer};
use std::sync::{Arc, Mutex};
use tokio::{
    sync::{Notify, broadcast},
    time::Instant,
};

struct Shared {
    sender: broadcast::Sender<Event>,
    buffer: Mutex<Buffer>,
    history: Mutex<crate::history::StatusTracker>,
    initial: Mutex<super::initial_sync::Coordinator>,
    counter_command: Mutex<Option<tokio::sync::mpsc::WeakSender<super::Command>>>,
    origin: Instant,
    changed: Arc<Notify>,
    /// Rust-only: durable-inbox receipts of buffered upserts, by message key
    /// (DURABLE_INBOX.md). The buffer holds events as JSON, so receipts wait
    /// here and rejoin their messages when the upsert leaves it.
    receipts: Mutex<std::collections::HashMap<String, crate::messages::own::Receipt>>,
    /// Upstream master #3524: the chat settings of a first sync, for the
    /// connection that runs it (`None` on other connections). Locked before
    /// the buffer, never after it.
    first_sync: Mutex<Option<crate::first_sync::FirstSync>>,
    /// Upstream master #3604's `onCaughtUp`: counts `PendingNotifications`.
    caught_up: tokio::sync::watch::Sender<u64>,
}
impl Drop for Shared {
    fn drop(&mut self) {
        self.changed.notify_one();
    }
}
#[derive(Clone)]
pub(super) struct Emitter(Arc<Shared>);
impl Shared {
    fn increment_counter(&self) {
        let command = self
            .counter_command
            .lock()
            .expect("counter command mutex")
            .as_ref()
            .and_then(tokio::sync::mpsc::WeakSender::upgrade);
        if let Some(command) = command {
            super::supervisor::detach("initial-sync counter", async move {
                let (reply, response) = tokio::sync::oneshot::channel();
                let result = async {
                    command
                        .send(super::Command::IncrementAccountSync {
                            only_first: false,
                            reply,
                        })
                        .await
                        .map_err(|_| Error::Closed(428))?;
                    response.await.map_err(|_| Error::Closed(428))?
                }
                .await;
                if let Err(error) = result {
                    tracing::warn!(?error, "initial sync counter update failed");
                }
            });
        }
    }
    /// Upstream master #3273's `syncAppStateInBackground`, from the timer:
    /// the connection's actor starts it.
    fn background_sync(&self) {
        let command = self
            .counter_command
            .lock()
            .expect("counter command mutex")
            .as_ref()
            .and_then(tokio::sync::mpsc::WeakSender::upgrade);
        if let Some(command) = command {
            super::supervisor::detach("background app-state sync", async move {
                let _ = command.send(super::Command::BackgroundAppStateSync).await;
            });
        }
    }
    fn status(&self, updates: Vec<crate::history::StatusUpdate>) {
        for update in updates {
            let _ = self.sender.send(Event::MessagingHistoryStatus(update));
        }
    }
    fn tick(&self) -> Option<std::time::Duration> {
        let mut buffer = self.buffer.lock().expect("event buffer mutex");
        let mut history = self.history.lock().expect("history progress mutex");
        let mut initial = self.initial.lock().expect("initial sync mutex");
        let now = self.origin.elapsed();
        loop {
            let mut timers = vec![];
            if let Some(at) = buffer.next_deadline() {
                timers.push((at, buffer.next_timer_registration().unwrap(), 0));
            }
            if let Some(at) = history.next_deadline() {
                timers.push((
                    at,
                    at.saturating_sub(std::time::Duration::from_secs(120)),
                    1,
                ));
            }
            if let Some(at) = initial.next_deadline() {
                timers.push((at, initial.registration_time().unwrap(), 2));
            }
            let (deadline, _, kind) = timers.into_iter().min()?;
            if deadline > now {
                return Some(deadline);
            }
            // A 120s pause timer was registered before any shorter buffer timer
            // sharing its deadline, so progress wins ties in the source clock.
            if kind == 1 {
                self.status(history.tick(deadline));
            } else if kind == 2 {
                let effects = initial.tick(deadline);
                if effects.flush
                    && let Err(error) = self.deliver(buffer.flush().1, buffer.is_buffering())
                {
                    tracing::error!(?error, "initial sync flush failed");
                }
                if effects.increment_counter {
                    self.increment_counter();
                }
                if effects.background_sync {
                    self.background_sync();
                }
            } else if let Err(error) = self.deliver(buffer.tick(deadline), buffer.is_buffering()) {
                tracing::error!(?error, "buffered event delivery failed");
            }
        }
    }
    /// Send buffered batches. Once the buffer stopped buffering, receipts
    /// whose messages were merged away are dropped: no receiver took them,
    /// so their rows stay for the next restart.
    fn deliver(&self, batches: Vec<Batch>, buffering: bool) -> Result<usize, Error> {
        let mut receivers = 0;
        let mut result = Ok(());
        'batches: for batch in batches {
            let events = match projection::decode(batch) {
                Ok(events) => events,
                Err(error) => {
                    result = Err(error);
                    break 'batches;
                }
            };
            for mut event in events {
                if let Event::MessagesUpserted(upsert) = &mut event {
                    self.attach_receipts(upsert);
                }
                receivers = self.sender.send(event).unwrap_or(0);
            }
        }
        if !buffering {
            let leftover = std::mem::take(&mut *self.receipts.lock().expect("receipts mutex"));
            drop(leftover);
        }
        result.map(|()| receivers)
    }
    /// Keep a buffered upsert's receipt for when it leaves the buffer.
    fn stash_receipt(&self, upsert: &mut crate::messages::own::Upsert) {
        if upsert.receipt.is_empty() {
            return;
        }
        let Some(key) = upsert.messages.first().and_then(|m| m.key.as_ref()) else {
            return;
        };
        let receipt = std::mem::take(&mut upsert.receipt);
        self.receipts
            .lock()
            .expect("receipts mutex")
            .entry(crate::messages::inbox::key_id(key))
            .or_default()
            .extend(receipt);
    }
    fn attach_receipts(&self, upsert: &mut crate::messages::own::Upsert) {
        let mut receipts = self.receipts.lock().expect("receipts mutex");
        if receipts.is_empty() {
            return;
        }
        for message in &upsert.messages {
            if let Some(key) = &message.key
                && let Some(receipt) = receipts.remove(&crate::messages::inbox::key_id(key))
            {
                upsert.receipt.extend(receipt);
            }
        }
    }
}
impl Emitter {
    pub fn new(capacity: usize) -> (Self, broadcast::Receiver<Event>) {
        let (sender, receiver) = broadcast::channel(capacity);
        let shared = Arc::new(Shared {
            sender,
            buffer: Mutex::new(Buffer::new()),
            history: Mutex::new(crate::history::StatusTracker::default()),
            initial: Mutex::new(super::initial_sync::Coordinator::default()),
            counter_command: Mutex::new(None),
            origin: Instant::now(),
            changed: Arc::new(Notify::new()),
            caught_up: tokio::sync::watch::Sender::new(0),
            receipts: Default::default(),
            first_sync: Mutex::new(None),
        });
        let weak = Arc::downgrade(&shared);
        let supervisor = weak.clone();
        let changed = shared.changed.clone();
        let flusher = async move {
            loop {
                let notified = changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let deadline = {
                    let Some(shared) = weak.upgrade() else {
                        break;
                    };
                    shared.tick().map(|d| shared.origin + d)
                };
                if let Some(deadline) = deadline {
                    tokio::select! {_ = tokio::time::sleep_until(deadline)=>(),_ = &mut notified=>()}
                } else {
                    notified.await;
                }
            }
        };
        tokio::spawn(async move {
            use futures_util::FutureExt as _;
            // Rust-only, as the stanza workers (see supervisor.rs): a panicked
            // flusher would leave buffered events unsent for good.
            if let Err(panic) = std::panic::AssertUnwindSafe(flusher).catch_unwind().await {
                let panic = super::supervisor::panic_message(panic.as_ref()).to_owned();
                let commands = supervisor
                    .upgrade()
                    .and_then(|shared| shared.counter_command.lock().ok()?.clone());
                if let Some(commands) = commands {
                    super::supervisor::report(&commands, "event buffer", panic).await;
                } else {
                    tracing::error!(panic, "event buffer worker panicked");
                }
            }
        });
        (Self(shared), receiver)
    }
    /// How many times the catch-up ended (`PendingNotifications`), to wait on.
    pub fn caught_up(&self) -> tokio::sync::watch::Receiver<u64> {
        self.0.caught_up.subscribe()
    }
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.0.sender.subscribe()
    }
    pub fn send(&self, event: Event) -> Result<usize, Error> {
        if matches!(
            event,
            Event::Connection(super::ConnectionState::Closed { .. })
        ) {
            // Upstream master #3524: what waits for a chat ends with the
            // socket. Taken before the buffer, as everywhere.
            *self.0.first_sync.lock().expect("first sync mutex") = None;
        }
        let mut buffer = self.0.buffer.lock().expect("event buffer mutex");
        match &event {
            Event::PendingNotifications => {
                self.0.caught_up.send_modify(|n| *n += 1);
                self.0
                    .history
                    .lock()
                    .expect("history progress mutex")
                    .pending_notifications()
            }
            Event::Connection(super::ConnectionState::Closed { .. }) => self
                .0
                .history
                .lock()
                .expect("history progress mutex")
                .close(),
            _ => (),
        }
        if matches!(
            event,
            Event::Connection(super::ConnectionState::Closed { .. })
        ) {
            self.0.initial.lock().expect("initial sync mutex").close();
        }
        self.0.changed.notify_one();
        if !buffer.is_buffering() {
            return Ok(self.0.sender.send(event).unwrap_or(0));
        }
        let mut event = event;
        if let Event::MessagesUpserted(upsert) = &mut event {
            self.0.stash_receipt(upsert);
        }
        let mut receivers = 0;
        for action in projection::project(event)? {
            let result = match action {
                projection::Action::Native(event) => {
                    receivers = self.0.sender.send(event).unwrap_or(0);
                    continue;
                }
                projection::Action::Payload(name, value) => buffer.emit(name, value),
                projection::Action::Chats(updates) => buffer.emit_native_chat_updates(updates),
            };
            match result {
                Ok(batches) => receivers = self.0.deliver(batches, buffer.is_buffering())?,
                Err(error) => {
                    self.0
                        .deliver(buffer.take_failed_emissions(), buffer.is_buffering())?;
                    return Err(error.into());
                }
            }
        }
        self.0.changed.notify_one();
        Ok(receivers)
    }
    /// Upstream master #3524: a connection of an account whose first sync
    /// hasn't been counted keeps the chat settings of that sync until their
    /// chat was emitted; any other connection keeps nothing.
    pub fn start_first_sync(&self, first: bool) {
        *self.0.first_sync.lock().expect("first sync mutex") =
            first.then(crate::first_sync::FirstSync::default);
    }
    /// The first sync was counted: no more chats are remembered, and what
    /// waits stays until its chat is there.
    pub fn finish_first_sync(&self) {
        if let Some(sync) = self.0.first_sync.lock().expect("first sync mutex").as_mut() {
            sync.finish();
        }
    }
    /// An event of an app-state change (upstream's `firstSync.sink`): chat
    /// settings of a first sync wait for their chat.
    pub fn send_sync_action(&self, event: Event) -> Result<usize, Error> {
        let mut first_sync = self.0.first_sync.lock().expect("first sync mutex");
        let Some(sync) = first_sync.as_mut() else {
            drop(first_sync);
            return self.send(event);
        };
        match event {
            Event::ChatsUpdated(updates) => {
                let mut receivers = 0;
                for updates in sync.chat_updates(updates) {
                    receivers = self.send(Event::ChatsUpdated(updates))?;
                }
                Ok(receivers)
            }
            Event::ChatsDeleted(ids) => {
                sync.delete(ids.iter().flatten().map(String::as_str));
                self.send(Event::ChatsDeleted(ids))
            }
            event => self.send(event),
        }
    }
    /// The chat update of a processed message (upstream's `addLive` after
    /// processMessage's `chats.update`).
    pub fn send_message_chat(
        &self,
        update: crate::messages::own::ChatUpdate,
    ) -> Result<usize, Error> {
        let mut first_sync = self.0.first_sync.lock().expect("first sync mutex");
        let Some(sync) = first_sync.as_mut() else {
            drop(first_sync);
            return self.send(Event::ChatsUpdated(vec![update]));
        };
        let result = self.send(Event::ChatsUpdated(vec![update.clone()]));
        sync.add_live(&update);
        result
    }
    /// Chats that were emitted (a history part, a created group): the
    /// settings that waited for them follow as one `chats.update`.
    pub fn first_sync_chats(&self, chats: &[crate::first_sync::SeenChat]) -> Result<usize, Error> {
        let mut first_sync = self.0.first_sync.lock().expect("first sync mutex");
        let Some(sync) = first_sync.as_mut() else {
            return Ok(0);
        };
        let updates = sync.add_chats(chats);
        if updates.is_empty() {
            return Ok(0);
        }
        self.send(Event::ChatsUpdated(updates))
    }
    pub fn buffer(&self) {
        self.0
            .buffer
            .lock()
            .expect("event buffer mutex")
            .buffer(self.0.origin.elapsed());
        self.0.changed.notify_one();
    }
    /// Online stanza admission releases the shared buffer immediately when its handler ends.
    pub fn node_scope(&self) -> NodeScope {
        self.buffer();
        NodeScope(Some(self.clone()))
    }
    pub fn set_counter_command(&self, command: tokio::sync::mpsc::WeakSender<super::Command>) {
        *self
            .0
            .counter_command
            .lock()
            .expect("counter command mutex") = Some(command);
    }
    pub fn initial_sync_phase(&self) -> super::initial_sync::Phase {
        self.0.initial.lock().expect("initial sync mutex").phase()
    }
    pub fn start_initial_sync(&self) -> bool {
        let mut buffer = self.0.buffer.lock().expect("event buffer mutex");
        let mut history = self.0.history.lock().expect("history progress mutex");
        let mut initial = self.0.initial.lock().expect("initial sync mutex");
        let effects = initial.begin_pending_notifications();
        if effects.buffer {
            history.pending_notifications();
            buffer.buffer(self.0.origin.elapsed());
        }
        self.0.changed.notify_one();
        effects.buffer
    }
    /// Whether app state is to be synced in the background (upstream master
    /// #3273: a first login with history off).
    pub fn select_initial_history(&self, will_sync: bool, counter: u32) -> bool {
        let effects = self
            .0
            .initial
            .lock()
            .expect("initial sync mutex")
            .select_history(will_sync, counter, self.0.origin.elapsed());
        self.0.changed.notify_one();
        effects.background_sync
    }
    /// Our own initial history notification. Whether app state is to be
    /// synced in the background (upstream master #3273: a skipped one on a
    /// first login).
    pub fn initial_history(&self, eligible: bool, counter: u32) -> Result<bool, Error> {
        let mut buffer = self.0.buffer.lock().expect("event buffer mutex");
        let effects = self
            .0
            .initial
            .lock()
            .expect("initial sync mutex")
            .history_notification(eligible, counter);
        if effects.flush {
            self.0.deliver(buffer.flush().1, buffer.is_buffering())?;
        }
        self.0.changed.notify_one();
        Ok(effects.background_sync)
    }
    pub fn initial_sync_complete(&self) -> Result<(), Error> {
        let mut buffer = self.0.buffer.lock().expect("event buffer mutex");
        self.0
            .initial
            .lock()
            .expect("initial sync mutex")
            .sync_completed();
        self.0.deliver(buffer.flush().1, buffer.is_buffering())?;
        self.0.changed.notify_one();
        Ok(())
    }
    pub fn history_notification(
        &self,
        notification: &crate::proto::message::HistorySyncNotification,
        eligible: bool,
    ) {
        let mut history = self.0.history.lock().expect("history progress mutex");
        self.0
            .status(history.observe(notification, eligible, self.0.origin.elapsed()));
        self.0.changed.notify_one();
    }
    /// Upstream master #3604's `whenEventSent`, for a history set: whether
    /// the buffer still holds one.
    pub fn holds_history(&self) -> bool {
        self.0
            .buffer
            .lock()
            .expect("event buffer mutex")
            .data()
            .history_present
    }
    pub fn is_buffering(&self) -> bool {
        self.0
            .buffer
            .lock()
            .expect("event buffer mutex")
            .is_buffering()
    }
    pub fn finish(&self, success: bool) {
        self.0
            .buffer
            .lock()
            .expect("event buffer mutex")
            .finish_function(self.0.origin.elapsed(), success);
        self.0.changed.notify_one();
    }
    pub fn flush(&self) -> Result<bool, Error> {
        let mut buffer = self.0.buffer.lock().expect("event buffer mutex");
        let (flushed, batches) = buffer.flush();
        let result = self.0.deliver(batches, buffer.is_buffering());
        self.0.changed.notify_one();
        result.map(|_| flushed)
    }
}
/// Unlike createBufferedFunction, processNodeWithBuffer calls flush immediately.
/// Native cancellation also releases the buffer through this guard.
pub(super) struct NodeScope(Option<Emitter>);
impl NodeScope {
    pub fn finish(mut self) -> Result<bool, Error> {
        self.0.take().expect("online node scope").flush()
    }
}
impl Drop for NodeScope {
    fn drop(&mut self) {
        if let Some(emitter) = self.0.take()
            && let Err(error) = emitter.flush()
        {
            tracing::warn!(?error, "online node buffer release failed");
        }
    }
}

/// A cancelled buffered operation follows the source's error/finally path.
pub(super) struct Scope(pub Option<Emitter>);
impl Scope {
    pub fn finish(mut self, success: bool) {
        if let Some(emitter) = self.0.take() {
            emitter.finish(success);
        }
    }
}
impl Drop for Scope {
    fn drop(&mut self) {
        if let Some(emitter) = &self.0 {
            emitter.finish(false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        auth::Contact,
        history,
        messages::{self, group_effects, own},
        proto,
        proto_json::JsonField,
        receipts,
    };
    use serde_json::{Value, json};
    use std::time::Duration;
    fn key(id: &str) -> proto::MessageKey {
        proto::MessageKey {
            remote_jid: Some("200@s.whatsapp.net".into()),
            id: Some(id.into()),
            from_me: Some(false),
            participant: None,
        }
    }
    fn message(id: &str) -> proto::WebMessageInfo {
        proto::WebMessageInfo {
            key: Some(key(id)),
            message_timestamp: Some(10),
            message: Some(proto::Message {
                conversation: Some(format!("body {id}")),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    fn upsert(
        id: &str,
        kind: own::UpsertKind,
        metadata: Option<messages::EnvelopeMetadata>,
    ) -> Event {
        Event::MessagesUpserted(own::Upsert {
            messages: vec![message(id)],
            kind,
            request_id: None,
            metadata: metadata.into_iter().collect(),
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        })
    }
    /// A message the phone sent back for a placeholder resend.
    fn recovered(event: Event) -> Event {
        let Event::MessagesUpserted(mut upsert) = event else {
            unreachable!()
        };
        upsert.request_id = Some("request".into());
        Event::MessagesUpserted(upsert)
    }
    fn metadata() -> messages::EnvelopeMetadata {
        messages::EnvelopeMetadata {
            key_metadata: messages::KeyMetadata {
                remote_jid_alt: Some("201@lid".into()),
                addressing_mode: "pn".into(),
                ..Default::default()
            },
            category: Some("peer".into()),
            retry_count: Some(2),
            author: "200@s.whatsapp.net".into(),
            sender: "200@s.whatsapp.net".into(),
            protobuf: false,
            plain_context_info: false,
            status: Default::default(),
        }
    }
    #[tokio::test(start_paused = true)]
    async fn history_pause_timer_orders_shared_deadlines_and_close_cancels_it() {
        use crate::history::ProgressState;
        let (emitter, mut receiver) = Emitter::new(32);
        emitter.send(Event::PendingNotifications).unwrap();
        receiver.try_recv().unwrap();
        let recent = proto::message::HistorySyncNotification {
            sync_type: Some(3),
            progress: Some(50),
            ..Default::default()
        };
        emitter.history_notification(&recent, true);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(90)).await;
        emitter.buffer();
        emitter
            .send(Event::ContactsUpserted(vec![Contact {
                id: "200@s.whatsapp.net".into(),
                ..Default::default()
            }]))
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
        let Event::MessagingHistoryStatus(status) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(status.status, ProgressState::Paused);
        assert!(!status.explicit);
        assert!(matches!(
            receiver.try_recv().unwrap(),
            Event::ContactsUpserted(_)
        ));
        emitter.send(Event::PendingNotifications).unwrap();
        receiver.try_recv().unwrap();
        emitter.history_notification(
            &proto::message::HistorySyncNotification {
                sync_type: Some(3),
                progress: Some(100),
                ..Default::default()
            },
            true,
        );
        assert!(receiver.try_recv().is_err());
        emitter
            .send(Event::Connection(super::super::ConnectionState::Closed {
                code: 428,
                message: "Connection Closed".into(),
                initiated_by: None,
            }))
            .unwrap();
        receiver.try_recv().unwrap();
        emitter.send(Event::PendingNotifications).unwrap();
        receiver.try_recv().unwrap();
        emitter.history_notification(&recent, true);
        emitter
            .send(Event::Connection(super::super::ConnectionState::Closed {
                code: 428,
                message: "Connection Closed".into(),
                initiated_by: None,
            }))
            .unwrap();
        receiver.try_recv().unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(120)).await;
        tokio::task::yield_now().await;
        assert!(receiver.try_recv().is_err());
        emitter.history_notification(&recent, true);
        drop(emitter);
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
    }
    /// Upstream writes a received envelope as a plain object holding a
    /// protobufjs message and an own send as a protobufjs message, also
    /// after the event buffer (as a live session showed).
    #[tokio::test]
    async fn upstream_json_tells_plain_envelopes_from_protobuf_messages() {
        use proto::web_message_info::Status;
        let edit = |id: &str| proto::WebMessageInfo {
            key: Some(key(id)),
            message_timestamp: Some(1792506508),
            status: Some(Status::Pending as i32),
            message: Some(proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(proto::message::protocol_message::Type::MessageEdit as i32),
                    ..Default::default()
                })),
                message_context_info: Some(proto::MessageContextInfo {
                    message_secret: Some(vec![1, 2, 3]),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let upsert = |id: &str, metadata: Option<messages::EnvelopeMetadata>| {
            Event::MessagesUpserted(own::Upsert {
                messages: vec![edit(id)],
                kind: own::UpsertKind::Notify,
                request_id: None,
                metadata: metadata.into_iter().collect(),
                metadata_indices: vec![],
                runtime_fields: vec![],
                receipt: Default::default(),
            })
        };
        let first = |event: Event| event.upstream().unwrap()[0].1["messages"][0].clone();
        let received = first(upsert("R", Some(metadata())));
        assert_eq!(received["messageTimestamp"], json!(1792506508));
        assert_eq!(received["status"], json!(Status::Pending as i32));
        assert_eq!(
            received["message"]["protocolMessage"]["type"],
            "MESSAGE_EDIT"
        );
        assert_eq!(
            received["message"]["messageContextInfo"]["messageSecret"],
            "AQID"
        );
        assert_eq!(received["key"]["remoteJidAlt"], "201@lid");
        let own = first(upsert("O", None));
        assert_eq!(own["messageTimestamp"], "1792506508");
        assert_eq!(own["status"], "PENDING");
        assert_eq!(own["message"]["protocolMessage"]["type"], "MESSAGE_EDIT");
        let (emitter, mut receiver) = Emitter::new(8);
        emitter.buffer();
        emitter.send(upsert("R", Some(metadata()))).unwrap();
        emitter.flush().unwrap();
        assert_eq!(first(receiver.try_recv().unwrap()), received);
    }
    /// Upstream master #3615: our own sent message (a protobufjs
    /// `WebMessageInfo`, `fromObject`) names our device in memory, but its
    /// key's JSON (`MessageKey.toJSON`) drops it; a message our phone sent
    /// arrives decoded, a plain key, so its `device: 0` shows. Buffered and
    /// not, the typed metadata keeps both.
    #[tokio::test]
    async fn own_sends_keep_device_out_of_their_key_json_received_copies_show_it() {
        let mut phone_sent = message("P");
        phone_sent.key.as_mut().unwrap().from_me = Some(true);
        let mut received = metadata();
        received.key_metadata.device = Some(0);
        let own_metadata = messages::EnvelopeMetadata {
            key_metadata: messages::KeyMetadata {
                device: Some(15),
                ..Default::default()
            },
            category: None,
            retry_count: None,
            author: "100:15@s.whatsapp.net".into(),
            sender: "200@s.whatsapp.net".into(),
            protobuf: true,
            plain_context_info: false,
            status: Default::default(),
        };
        let mut sent = message("O");
        sent.key.as_mut().unwrap().from_me = Some(true);
        let upsert = Event::MessagesUpserted(own::Upsert {
            messages: vec![sent, phone_sent],
            kind: own::UpsertKind::Append,
            request_id: None,
            metadata: vec![own_metadata, received],
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt: Default::default(),
        });
        let keys = |event: &Event| {
            let (_, value) = event.upstream().unwrap().remove(0);
            (
                value["messages"][0]["key"].clone(),
                value["messages"][1]["key"].clone(),
            )
        };
        let (own_key, phone_key) = keys(&upsert);
        assert_eq!(own_key.get("device"), None);
        assert_eq!(own_key.get("addressingMode"), None);
        assert_eq!(phone_key["device"], json!(0));
        assert_eq!(phone_key["fromMe"], json!(true));
        let (emitter, mut receiver) = Emitter::new(8);
        emitter.buffer();
        emitter.send(upsert.clone()).unwrap();
        emitter.flush().unwrap();
        let flushed = receiver.try_recv().unwrap();
        assert_eq!(keys(&flushed), (own_key, phone_key));
        let Event::MessagesUpserted(flushed) = flushed else {
            panic!("not an upsert")
        };
        assert_eq!(
            flushed.metadata_for(0).and_then(|m| m.key_metadata.device),
            Some(15)
        );
        assert_eq!(
            flushed.metadata_for(1).and_then(|m| m.key_metadata.device),
            Some(0)
        );
    }
    /// Upstream master #3399: `messaging-history.error` isn't buffered.
    #[tokio::test]
    async fn a_history_error_passes_the_buffer() {
        let (emitter, mut receiver) = Emitter::new(8);
        emitter.buffer();
        emitter
            .send(Event::MessagingHistoryError(
                crate::history::DownloadFailure {
                    sync_type: Some(0),
                    chunk_order: Some(1),
                    peer_data_request_session_id: None,
                    retriable: false,
                    attempts: 1,
                },
            ))
            .unwrap();
        assert!(matches!(
            receiver.try_recv().unwrap(),
            Event::MessagingHistoryError(_)
        ));
        assert!(emitter.is_buffering());
    }
    #[tokio::test(start_paused = true)]
    async fn completion_auto_flush_and_last_handle_drop_drive_timers_without_leaks() {
        let (emitter, mut receiver) = Emitter::new(64);
        emitter.buffer();
        emitter
            .send(Event::ContactsUpserted(vec![Contact {
                id: "200@s.whatsapp.net".into(),
                name: Some("first".into()),
                ..Default::default()
            }]))
            .unwrap();
        emitter
            .send(Event::ContactsUpdated(vec![Contact {
                id: "200@s.whatsapp.net".into(),
                name: Some("latest".into()),
                ..Default::default()
            }]))
            .unwrap();
        emitter.send(Event::PendingNotifications).unwrap();
        assert!(matches!(
            receiver.try_recv().unwrap(),
            Event::PendingNotifications
        ));
        emitter.finish(true);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(99)).await;
        assert!(receiver.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        let Event::ContactsUpserted(contacts) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(contacts[0].name.as_deref(), Some("latest"));
        assert!(!emitter.is_buffering());
        emitter.buffer();
        emitter
            .send(upsert("M", own::UpsertKind::Notify, None))
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(30)).await;
        tokio::task::yield_now().await;
        assert!(matches!(
            receiver.try_recv().unwrap(),
            Event::MessagesUpserted(_)
        ));
        assert!(!emitter.is_buffering());
        drop(emitter);
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
    }
    #[tokio::test(start_paused = true)]
    async fn failed_and_cancelled_scopes_flush_and_unbuffered_events_keep_native_data() {
        let (emitter, mut receiver) = Emitter::new(32);
        emitter
            .send(recovered(upsert(
                "M",
                own::UpsertKind::Notify,
                Some(metadata()),
            )))
            .unwrap();
        let Event::MessagesUpserted(first) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(first.request_id.as_deref(), Some("request"));
        assert_eq!(first.metadata_for(0), Some(&metadata()));
        emitter.buffer();
        emitter.buffer();
        emitter
            .send(upsert("M", own::UpsertKind::Notify, None))
            .unwrap();
        Scope(Some(emitter.clone())).finish(false);
        assert_eq!(emitter.0.buffer.lock().unwrap().buffer_count(), 1);
        drop(Scope(Some(emitter.clone())));
        assert_eq!(emitter.0.buffer.lock().unwrap().buffer_count(), 0);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        assert!(matches!(
            receiver.try_recv().unwrap(),
            Event::MessagesUpserted(_)
        ));
        assert!(!emitter.is_buffering());
    }
    /// Upstream 7.2.3 (#3156): a message the phone sent back goes out at once,
    /// keeping its request id and what reached the buffered placeholder.
    #[tokio::test]
    async fn a_recovered_message_skips_the_buffer_with_the_placeholders_changes() {
        let (emitter, mut receiver) = Emitter::new(64);
        emitter.buffer();
        emitter
            .send(upsert("M", own::UpsertKind::Notify, None))
            .unwrap();
        emitter
            .send(Event::MessagesStarred(vec![crate::app_state::StarUpdate {
                key: key("M"),
                starred: true,
            }]))
            .unwrap();
        emitter
            .send(recovered(upsert(
                "M",
                own::UpsertKind::Notify,
                Some(metadata()),
            )))
            .unwrap();
        let Event::MessagesUpserted(recovered) = receiver.try_recv().unwrap() else {
            panic!("expected the recovered message at once")
        };
        assert_eq!(recovered.request_id.as_deref(), Some("request"));
        assert_eq!(recovered.messages[0].starred, Some(true));
        assert_eq!(recovered.metadata_for(0), Some(&metadata()));
        emitter.flush().unwrap();
        // The superseded placeholder is not delivered after it.
        while let Ok(event) = receiver.try_recv() {
            assert!(!matches!(event, Event::MessagesUpserted(_)), "{event:?}");
        }
    }
    #[tokio::test]
    async fn message_absorption_keeps_sparse_metadata_complete_payload_and_read_counters() {
        let (emitter, mut receiver) = Emitter::new(64);
        emitter.buffer();
        emitter
            .send(Event::ChatsUpdated(vec![own::ChatUpdate {
                id: "200@s.whatsapp.net".into(),
                unread_count: Some(2),
                ..Default::default()
            }]))
            .unwrap();
        emitter
            .send(upsert("OWN", own::UpsertKind::Notify, None))
            .unwrap();
        emitter
            .send(upsert("M", own::UpsertKind::Notify, Some(metadata())))
            .unwrap();
        emitter
            .send(Event::MessagesStarred(vec![crate::app_state::StarUpdate {
                key: key("M"),
                starred: true,
            }]))
            .unwrap();
        emitter
            .send(Event::MessagesUpdated(vec![receipts::MessageUpdate {
                key: key("M"),
                status: proto::web_message_info::Status::Read,
            }]))
            .unwrap();
        emitter
            .send(Event::MessageReactions(vec![own::ReactionUpdate {
                key: Some(key("M")),
                key_metadata: None,
                reaction: proto::Reaction {
                    key: Some(key("R")),
                    text: Some("👍".into()),
                    ..Default::default()
                },
            }]))
            .unwrap();
        emitter
            .send(Event::MessageReceiptsUpdated(vec![receipts::UserUpdate {
                key: key("M"),
                user_jid: "300@s.whatsapp.net".into(),
                receipt_timestamp: Some(20.0),
                read_timestamp: None,
                played_timestamp: None,
            }]))
            .unwrap();
        emitter
            .send(Event::MessageReceiptsUpdated(vec![receipts::UserUpdate {
                key: key("M"),
                user_jid: "300@s.whatsapp.net".into(),
                receipt_timestamp: None,
                read_timestamp: Some(24.0),
                played_timestamp: None,
            }]))
            .unwrap();
        assert!(receiver.try_recv().is_err());
        emitter.flush().unwrap();
        let mut received = None;
        let mut chat = None;
        while let Ok(event) = receiver.try_recv() {
            match event {
                Event::MessagesUpserted(v) => received = Some(v),
                Event::ChatsUpdated(v) => chat = Some(v),
                _ => panic!("unexpected output"),
            }
        }
        let upsert = received.unwrap();
        assert_eq!(upsert.messages.len(), 2);
        assert_eq!(upsert.request_id, None);
        assert_eq!(upsert.metadata_for(0), None);
        assert_eq!(upsert.metadata_for(1), Some(&metadata()));
        let message = &upsert.messages[1];
        assert_eq!(
            message.message.as_ref().unwrap().conversation.as_deref(),
            Some("body M")
        );
        assert_eq!(message.status, Some(4));
        assert_eq!(message.starred, Some(true));
        // A receipt's time does not replace the send time (upstream 7.2.0).
        assert_ne!(message.message_timestamp, Some(25));
        assert_eq!(message.reactions[0].text.as_deref(), Some("👍"));
        assert_eq!(message.user_receipt[0].receipt_timestamp, Some(20));
        assert_eq!(message.user_receipt[0].read_timestamp, Some(24));
        assert_eq!(chat.unwrap()[0].unread_count, Some(1));
    }
    #[tokio::test]
    async fn all_update_variants_consolidate_and_type_mismatch_releases_previous_messages() {
        let (emitter, mut receiver) = Emitter::new(64);
        emitter.buffer();
        emitter
            .send(upsert("A", own::UpsertKind::Append, None))
            .unwrap();
        emitter
            .send(upsert("N", own::UpsertKind::Notify, None))
            .unwrap();
        let Event::MessagesUpserted(append) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(append.kind, own::UpsertKind::Append);
        emitter
            .send(Event::MessagesDeleted(vec![key("N")]))
            .unwrap();
        emitter
            .send(Event::MessagesStarred(vec![crate::app_state::StarUpdate {
                key: key("M"),
                starred: true,
            }]))
            .unwrap();
        emitter
            .send(Event::MessagesUpdated(vec![receipts::MessageUpdate {
                key: key("M"),
                status: proto::web_message_info::Status::Read,
            }]))
            .unwrap();
        emitter
            .send(Event::MessageStubsUpdated(vec![
                messages::incoming::StubUpdate {
                    key: key("M"),
                    parameters: vec!["new".into()],
                },
            ]))
            .unwrap();
        let body = Box::new(proto::Message {
            conversation: Some("edited".into()),
            ..Default::default()
        });
        emitter
            .send(Event::MessageContentsUpdated(vec![
                crate::media::ContentUpdate {
                    key: key("M"),
                    message: Some(body.clone()),
                },
            ]))
            .unwrap();
        emitter
            .send(Event::MessageMutations(vec![
                own::Mutation::Edit {
                    key: key("M"),
                    message: body.clone(),
                    timestamp: 30.0,
                    edit_timestamp_ms: None,
                    key_metadata: None,
                },
                own::Mutation::Revoke {
                    key: key("R"),
                    original_key: key("REVOKE"),
                    key_metadata: None,
                },
            ]))
            .unwrap();
        emitter
            .send(Event::MessageReactions(vec![own::ReactionUpdate {
                key: Some(key("M")),
                key_metadata: None,
                reaction: proto::Reaction {
                    key: Some(key("USER")),
                    text: Some("".into()),
                    ..Default::default()
                },
            }]))
            .unwrap();
        emitter
            .send(Event::MessageReceiptsUpdated(vec![receipts::UserUpdate {
                key: key("M"),
                user_jid: "300@s.whatsapp.net".into(),
                receipt_timestamp: Some(20.0),
                read_timestamp: None,
                played_timestamp: None,
            }]))
            .unwrap();
        emitter
            .send(Event::ChatsDeleted(vec![Some(
                "deleted@s.whatsapp.net".into(),
            )]))
            .unwrap();
        emitter.flush().unwrap();
        let mut observed = 0;
        while let Ok(event) = receiver.try_recv() {
            match event {
                Event::MessagesDeleted(v) => {
                    assert_eq!(v, vec![key("N")]);
                    observed += 1;
                }
                Event::MessageUpdates(v) => {
                    assert_eq!(v.len(), 2);
                    assert_eq!(v[0].key, key("M"));
                    assert_eq!(v[0].info.starred, Some(true));
                    assert_eq!(v[0].info.status, Some(4));
                    assert_eq!(v[0].info.message_timestamp, Some(30));
                    assert_eq!(v[0].info.message_stub_parameters, vec!["new"]);
                    assert_eq!(v[0].info.message.as_ref(), Some(body.as_ref()));
                    // A whole number of seconds, as upstream's `Math.floor` gives it.
                    assert_eq!(v[0].update_value()["messageTimestamp"], json!(30));
                    assert_eq!(v[1].key, key("R"));
                    assert_eq!(v[1].info.key, Some(key("REVOKE")));
                    assert_eq!(v[1].update_value()["message"], serde_json::Value::Null);
                    observed += 1;
                }
                Event::MessageReactions(v) => {
                    assert_eq!(v[0].reaction.text.as_deref(), Some(""));
                    observed += 1;
                }
                Event::MessageReceiptsUpdated(v) => {
                    assert_eq!(v[0].receipt_timestamp, Some(20.0));
                    observed += 1;
                }
                Event::ChatsDeleted(v) => {
                    assert_eq!(v, vec![Some("deleted@s.whatsapp.net".into())]);
                    observed += 1;
                }
                _ => panic!("unexpected output {event:?}"),
            }
        }
        assert_eq!(observed, 5);
    }
    #[tokio::test]
    async fn reactions_from_pn_and_lid_keys_replace_the_same_author() {
        let (emitter, mut receiver) = Emitter::new(32);
        emitter.buffer();
        emitter
            .send(upsert("M", own::UpsertKind::Notify, None))
            .unwrap();
        for (remote, text, key_metadata) in [
            ("200@s.whatsapp.net", "first", Some(metadata().key_metadata)),
            ("201@lid", "latest", None),
        ] {
            let mut reactor = key("R");
            reactor.remote_jid = Some(remote.into());
            emitter
                .send(Event::MessageReactions(vec![own::ReactionUpdate {
                    key: Some(key("M")),
                    reaction: proto::Reaction {
                        key: Some(reactor),
                        text: Some(text.into()),
                        ..Default::default()
                    },
                    key_metadata,
                }]))
                .unwrap();
        }
        emitter.flush().unwrap();
        let Event::MessagesUpserted(upsert) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(upsert.messages[0].reactions.len(), 1);
        assert_eq!(
            upsert.messages[0].reactions[0].text.as_deref(),
            Some("latest")
        );
    }
    #[tokio::test]
    async fn history_and_group_projections_preserve_conditions_metadata_and_first_group_update() {
        let (emitter, mut receiver) = Emitter::new(64);
        emitter.buffer();
        emitter
            .send(Event::ChatsUpdated(vec![own::ChatUpdate {
                id: "200@s.whatsapp.net".into(),
                pinned: Some(Some(1_791_799_695_000.0)),
                conditional: Some(crate::app_state::ChatCondition {
                    id: "200@s.whatsapp.net".into(),
                    message_range: None,
                }),
                ..Default::default()
            }]))
            .unwrap();
        let mut sync = proto::HistorySync {
            sync_type: 0,
            conversations: vec![proto::Conversation {
                id: "200@s.whatsapp.net".into(),
                messages: vec![proto::HistorySyncMsg {
                    message: Some(message("M")),
                    msg_order_id: None,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let set = history::Set {
            data: history::process(&mut sync).unwrap(),
            is_latest: Some(true),
            chunk_order: Some(0),
            peer_data_request_session_id: Some("".into()),
            buffered: false,
            group_history: false,
        };
        emitter.send(Event::MessagingHistorySet(set)).unwrap();
        emitter
            .send(upsert("M", own::UpsertKind::Notify, Some(metadata())))
            .unwrap();
        // Source absorbs only matching history messages; a new one stays an upsert.
        emitter
            .send(upsert("NEW", own::UpsertKind::Notify, None))
            .unwrap();
        let author = group_effects::Author {
            jid: Some("300@s.whatsapp.net".into()),
            pn: None,
            username: Some("alice".into()),
        };
        let first = group_effects::GroupEvent::Changed {
            id: "group@g.us".into(),
            author: author.clone(),
            change: group_effects::Change::Announce(true),
        };
        let second = group_effects::GroupEvent::Changed {
            id: "group@g.us".into(),
            author: author.clone(),
            change: group_effects::Change::Restrict(true),
        };
        // A suspension (round D, row 14) passes through the buffer like the others.
        let third = group_effects::GroupEvent::Changed {
            id: "group@g.us".into(),
            author,
            change: group_effects::Change::Suspended(true),
        };
        // A fetched metadata update for the same group is kept beside the changes.
        let metadata_update: crate::groups::Metadata = serde_json::from_value(json!({
            "id": "group@g.us", "addressingMode": "lid", "subject": "S", "restrict": false,
            "announce": false, "isCommunity": false, "isCommunityAnnounce": false,
            "joinApprovalMode": false, "memberAddMode": false, "participants": []
        }))
        .unwrap();
        emitter
            .send(Event::GroupEffects(vec![
                first.clone(),
                second.clone(),
                third.clone(),
            ]))
            .unwrap();
        emitter
            .send(Event::GroupsUpdated(vec![metadata_update.clone()]))
            .unwrap();
        emitter.flush().unwrap();
        let mut history_seen = false;
        let mut group_seen = false;
        let mut metadata_seen = false;
        while let Ok(event) = receiver.try_recv() {
            match event {
                Event::MessagingHistorySet(set) => {
                    assert_eq!(set.data.messages.len(), 1);
                    assert_eq!(set.data.message_metadata[0], Some(metadata()));
                    assert_eq!(
                        set.data.message_value(0).unwrap()["key"]["remoteJidAlt"],
                        json!("201@lid")
                    );
                    assert_eq!(set.is_latest, Some(true));
                    assert_eq!(set.chunk_order, Some(0));
                    assert_eq!(set.peer_data_request_session_id.as_deref(), Some(""));
                    assert_eq!(
                        set.data.chats[0].to_value()["pinned"],
                        json!(1_791_799_695_000_u64)
                    );
                    history_seen = true;
                }
                Event::GroupsUpdated(v) => {
                    assert_eq!(v, vec![metadata_update.clone()]);
                    // In the order they came: the changes, then the fetched metadata.
                    assert!(group_seen);
                    metadata_seen = true;
                }
                Event::GroupEffects(v) => {
                    // Upstream 7.3.0 (22c28784): a later update for the group is kept.
                    assert_eq!(v, vec![first.clone(), second.clone(), third.clone()]);
                    group_seen = true;
                }
                Event::MessagesUpserted(v) => {
                    assert_eq!(
                        v.messages[0].key.as_ref().unwrap().id.as_deref(),
                        Some("NEW")
                    );
                    assert_eq!(v.metadata_for(0), None);
                }
                _ => (),
            }
        }
        assert!(history_seen && group_seen && metadata_seen);
    }
    /// An imported group history bundle's set has upstream's shapes: alone,
    /// `{chats, contacts, messages}`; buffered alone, no sync metadata; buffered
    /// with a sync chunk, the chunk's metadata (upstream 7.2.0, #3033).
    #[tokio::test]
    async fn imported_group_history_sets_keep_upstreams_shapes() {
        fn set(ids: &[&str], sync: Option<i32>) -> Event {
            Event::MessagingHistorySet(history::Set {
                data: history::Processed {
                    chats: vec![],
                    contacts: vec![],
                    messages: ids.iter().map(|id| message(id)).collect(),
                    message_metadata: vec![],
                    message_runtime_fields: vec![],
                    lid_pn_mappings: vec![],
                    past_participants: vec![],
                    sync_type: sync.unwrap_or(0),
                    progress: sync.map(|_| 40),
                    nct_salt: None,
                },
                is_latest: sync.map(|_| true),
                chunk_order: sync.map(|_| 3),
                peer_data_request_session_id: sync.map(|_| "P".into()),
                buffered: false,
                group_history: sync.is_none(),
            })
        }
        fn fields(event: &Event) -> Value {
            let entries = event.upstream().unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].0, "messaging-history.set");
            let mut value = entries[0].1.clone();
            let ids: Vec<_> = value["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| m["key"]["id"].clone())
                .collect();
            let object = value.as_object_mut().unwrap();
            object.insert("messages".into(), json!(ids));
            json!(object)
        }
        let (emitter, mut receiver) = Emitter::new(16);
        emitter.send(set(&["G"], None)).unwrap();
        let event = receiver.try_recv().unwrap();
        assert!(matches!(&event, Event::MessagingHistorySet(s) if s.group_history && !s.buffered));
        let value = fields(&event);
        assert_eq!(
            value,
            json!({"chats": [], "contacts": [], "messages": ["G"]})
        );
        assert_eq!(
            value.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["chats", "contacts", "messages"]
        );

        emitter.buffer();
        emitter.send(set(&["G"], None)).unwrap();
        emitter.send(set(&["H"], None)).unwrap();
        emitter.flush().unwrap();
        let event = receiver.try_recv().unwrap();
        assert!(matches!(&event, Event::MessagingHistorySet(s) if s.group_history && s.buffered));
        assert_eq!(
            fields(&event),
            json!({"chats": [], "messages": ["G", "H"], "contacts": [], "isLatest": false})
        );

        emitter.buffer();
        emitter.send(set(&["S"], Some(2))).unwrap();
        emitter.send(set(&["T"], None)).unwrap();
        emitter.flush().unwrap();
        let event = receiver.try_recv().unwrap();
        let Event::MessagingHistorySet(typed) = &event else {
            panic!("{event:?}")
        };
        assert!(!typed.group_history && typed.buffered);
        assert_eq!(
            (typed.data.sync_type, typed.data.progress, typed.chunk_order),
            (2, Some(40), Some(3))
        );
        assert_eq!(
            fields(&event),
            json!({"chats": [], "messages": ["S", "T"], "contacts": [], "syncType": 2,
                "progress": 40, "isLatest": true, "chunkOrder": 3, "peerDataRequestSessionId": "P"})
        );
    }
    /// Upstream master #3282: buffered history chunks keep their LID-PN pairs,
    /// each once, in the set they are flushed as.
    #[tokio::test]
    async fn buffered_history_sets_keep_their_lid_pn_mappings() {
        let set = |lid: &str| {
            Event::MessagingHistorySet(history::Set {
                data: history::Processed {
                    chats: vec![],
                    contacts: vec![],
                    messages: vec![],
                    message_metadata: vec![],
                    message_runtime_fields: vec![],
                    lid_pn_mappings: vec![crate::signal::mapping::Mapping {
                        lid: lid.into(),
                        pn: "100@s.whatsapp.net".into(),
                    }],
                    past_participants: vec![],
                    sync_type: 2,
                    progress: None,
                    nct_salt: None,
                },
                is_latest: Some(true),
                chunk_order: None,
                peer_data_request_session_id: None,
                buffered: false,
                group_history: false,
            })
        };
        let (emitter, mut receiver) = Emitter::new(16);
        emitter.buffer();
        emitter.send(set("900@lid")).unwrap();
        emitter.send(set("901@lid")).unwrap();
        emitter.flush().unwrap();
        let Event::MessagingHistorySet(typed) = receiver.try_recv().unwrap() else {
            panic!()
        };
        assert!(typed.buffered);
        let lids: Vec<_> = typed
            .data
            .lid_pn_mappings
            .iter()
            .map(|m| m.lid.as_str())
            .collect();
        assert_eq!(lids, ["900@lid", "901@lid"]);
    }
}
