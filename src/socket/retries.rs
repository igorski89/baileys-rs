use super::{Command, Error, RelayOptions, Socket, load_credentials};
use crate::signal::direct::Scope;
use crate::{jid, messages, proto, relay};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::oneshot;
/// Retry counters and pending placeholder resends. Built-in stores are emptied
/// when the connection ends; caller-supplied ones are left alone.
pub(super) struct RetryRequests {
    counts: crate::cache::Cache<u64>,
    placeholders: crate::cache::Cache<Option<messages::Envelope>>,
    own_counts: Option<Arc<crate::cache::MemoryStore<u64>>>,
    own_placeholders: Option<Arc<crate::cache::MemoryStore<Option<messages::Envelope>>>>,
    pub serial: tokio::sync::Mutex<()>,
    /// Makes a placeholder request's check and record one step, so two
    /// requests for one id can't both find nothing and both ask the phone.
    /// Shared by every socket given the same cache (upstream 7.2.3, #3142).
    placeholder_claim: Arc<tokio::sync::Mutex<()>>,
    /// Ids whose placeholder request is still in its delay, each with the token
    /// of the request that owns it. A decrypted message removes its id to cancel
    /// the request; a newer request replaces the token (upstream 7.2.3, #3142).
    pending_placeholders: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    next_placeholder_token: std::sync::atomic::AtomicU64,
    /// Makes each counter update a read and write no other update interleaves
    /// with (upstream 7.1.0's retry locks, H9).
    count_lock: tokio::sync::Mutex<()>,
    /// Ids the phone was not asked for because there was no connection
    /// (upstream master #3549): a later retry of the same message asks, even
    /// when it is not its first. The last 1024.
    skipped_placeholders: std::sync::Mutex<std::collections::VecDeque<String>>,
}
const SKIPPED_PLACEHOLDERS_MAX: usize = 1024;
impl RetryRequests {
    pub(super) fn new(
        counts: Option<crate::cache::Cache<u64>>,
        placeholders: Option<crate::cache::Cache<Option<messages::Envelope>>>,
    ) -> Self {
        use crate::cache::{Cache, MemoryStore};
        let ttl = Duration::from_secs(3600);
        let own_counts = counts.is_none().then(|| Arc::new(MemoryStore::new(ttl)));
        let own_placeholders = placeholders
            .is_none()
            .then(|| Arc::new(MemoryStore::new(ttl)));
        let placeholder_claim = match &placeholders {
            Some(cache) => shared_claim(cache.identity()),
            None => Default::default(),
        };
        Self {
            counts: counts
                .or_else(|| own_counts.clone().map(|store| Cache::from_arc(store)))
                .expect("a retry counter store"),
            placeholders: placeholders
                .or_else(|| own_placeholders.clone().map(|store| Cache::from_arc(store)))
                .expect("a placeholder store"),
            own_counts,
            own_placeholders,
            serial: Default::default(),
            placeholder_claim,
            pending_placeholders: Default::default(),
            next_placeholder_token: Default::default(),
            count_lock: Default::default(),
            skipped_placeholders: Default::default(),
        }
    }
    fn skipped(&self) -> std::sync::MutexGuard<'_, std::collections::VecDeque<String>> {
        self.skipped_placeholders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    fn skip_placeholder(&self, id: &str) {
        let mut skipped = self.skipped();
        skipped.retain(|s| s != id);
        skipped.push_back(id.to_owned());
        while skipped.len() > SKIPPED_PLACEHOLDERS_MAX {
            skipped.pop_front();
        }
    }
    fn was_skipped(&self, id: &str) -> bool {
        self.skipped().iter().any(|s| s == id)
    }
    fn take_skipped(&self, id: &str) {
        self.skipped().retain(|s| s != id);
    }
    pub(super) fn clear(&self) {
        if let Some(store) = &self.own_counts {
            store.clear();
        }
        if let Some(store) = &self.own_placeholders {
            store.clear();
        }
    }
    fn pending(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, u64>> {
        self.pending_placeholders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    pub(super) fn has_pending_placeholder(&self, id: &str) -> bool {
        self.pending().contains_key(id)
    }
    /// Cancels a pending placeholder request at once: it checks its marker before
    /// asking the phone. The cache entry is cleared afterwards, under the claim,
    /// unless a newer request took it (upstream's cancelPlaceholderResend).
    pub(super) fn cancel_placeholder(self: &Arc<Self>, id: &str) {
        self.pending().remove(id);
        let requests = self.clone();
        let id = id.to_owned();
        super::supervisor::detach("placeholder cancel", async move {
            let _claim = requests.placeholder_claim.lock().await;
            if !requests.has_pending_placeholder(&id) {
                requests.placeholders.del(&id).await;
            }
        });
    }
    /// A caller's cache can outlive this socket: cancel every pending request so
    /// its entries don't block later ones.
    pub(super) fn cancel_all_placeholders(self: &Arc<Self>) {
        let ids: Vec<_> = self.pending().keys().cloned().collect();
        for id in ids {
            self.cancel_placeholder(&id);
        }
    }
    pub(super) async fn count(&self, key: &str) -> u64 {
        self.counts.get(key).await.unwrap_or(0)
    }
    /// Increments the counter and returns the new count.
    pub(super) async fn increment(&self, key: &str) -> u64 {
        self.increment_from(key, 0).await.0
    }
    /// Increments the counter, continuing from `floor` when it is higher,
    /// and returns the new count and whether no count was stored before
    /// (upstream master #3301's `incrementRetryAndGet`).
    pub(super) async fn increment_from(&self, key: &str, floor: u64) -> (u64, bool) {
        let _lock = self.count_lock.lock().await;
        let stored = self.count(key).await;
        let count = stored.max(floor).saturating_add(1);
        self.counts.set(key, count).await;
        (count, stored == 0)
    }
    /// Stores `count`, ordered with the increments.
    pub(super) async fn set_count(&self, key: &str, count: u64) {
        let _lock = self.count_lock.lock().await;
        self.counts.set(key, count).await;
    }
}
/// One claim lock per caller-supplied placeholder cache, shared by the sockets
/// using it, so a closing socket can't clear an entry a replacement wrote.
fn shared_claim(cache: usize) -> Arc<tokio::sync::Mutex<()>> {
    use std::sync::{LazyLock, Mutex, Weak};
    static CLAIMS: LazyLock<Mutex<std::collections::HashMap<usize, Weak<tokio::sync::Mutex<()>>>>> =
        LazyLock::new(Default::default);
    let mut claims = CLAIMS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    claims.retain(|_, claim| claim.strong_count() > 0);
    if let Some(claim) = claims.get(&cache).and_then(Weak::upgrade) {
        return claim;
    }
    let claim = Arc::new(tokio::sync::Mutex::new(()));
    claims.insert(cache, Arc::downgrade(&claim));
    claim
}
impl Socket {
    pub async fn send_peer_data_operation_message(
        &self,
        request: proto::message::PeerDataOperationRequestMessage,
    ) -> Result<String, Error> {
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let me = jid::Jid::parse(credentials.me_id()?)
            .ok_or(relay::Error::Recipient)?
            .normalized();
        // Upstream 7.3.0 (aa87fba6): WhatsApp Web marks only on-demand history
        // requests as privacy sensitive.
        let history = request.peer_data_operation_request_type
            == Some(proto::message::PeerDataOperationRequestType::HistorySyncOnDemand as i32);
        let message = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                peer_data_operation_request_message: Some(request),
                r#type: Some(
                    proto::message::protocol_message::Type::PeerDataOperationRequestMessage as i32,
                ),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut options = RelayOptions::default();
        options
            .stanza
            .additional_attributes
            .insert("category".into(), "peer".into());
        options
            .stanza
            .additional_attributes
            .insert("push_priority".into(), "high_force".into());
        if history {
            options
                .stanza
                .additional_attributes
                .insert("privacy_sensitive".into(), "1".into());
        }
        options
            .stanza
            .additional_nodes
            .push(crate::binary::BinaryNode::new("meta").attr("appdata", "default"));
        self.relay_message(&me, message, options).await
    }
    /// Retain original metadata while waiting for a phone's placeholder response.
    /// Ask the phone for `count` messages older than the given one. The reply arrives
    /// as an on-demand history notification; the returned ID is the request stanza's.
    pub async fn fetch_message_history(
        &self,
        count: i32,
        oldest: &proto::MessageKey,
        oldest_timestamp_ms: i64,
    ) -> Result<String, Error> {
        self.send_peer_data_operation_message(crate::history::on_demand_request(
            count,
            oldest,
            oldest_timestamp_ms,
        ))
        .await
    }
    /// Ask the phone for its most recent chats with their latest messages
    /// (upstream master #3286's `fetchRecentConversations`; upstream's
    /// defaults, like WhatsApp Web's, are 10 and 10). The answer arrives as
    /// `messaging-history.set` with the sync type
    /// `RECENT_CONVERSATIONS_ON_DEMAND`. Both counts must be above 0.
    pub async fn fetch_recent_conversations(
        &self,
        conversation_count: u32,
        messages_per_conversation: u32,
    ) -> Result<String, Error> {
        if conversation_count == 0 || messages_per_conversation == 0 {
            return Err(Error::Config);
        }
        self.send_peer_data_operation_message(crate::history::recent_conversations_request(
            conversation_count,
            messages_per_conversation,
        ))
        .await
    }
    /// [`fetch_message_history`](Self::fetch_message_history), then wait up to
    /// `limit` for the phone's answer. Not upstream API: upstream emits the
    /// answer as `messaging-history.set` and leaves matching it to the caller.
    /// The phone must be online; without an answer this ends in `Timeout`.
    pub async fn fetch_message_history_set(
        &self,
        count: i32,
        oldest: &proto::MessageKey,
        oldest_timestamp_ms: i64,
        limit: Duration,
    ) -> Result<crate::history::Set, Error> {
        let chat = oldest.remote_jid.clone().ok_or(relay::Error::Recipient)?;
        let events = self.subscribe();
        let id = self
            .fetch_message_history(count, oldest, oldest_timestamp_ms)
            .await?;
        self.wait_for_history_set(events, &id, &chat, limit).await
    }
    /// Wait on `events`, subscribed before the request was sent, for the
    /// on-demand history set answering it (see [`crate::history::Set::answers`]).
    pub async fn wait_for_history_set(
        &self,
        mut events: tokio::sync::broadcast::Receiver<super::Event>,
        request_id: &str,
        chat: &str,
        limit: Duration,
    ) -> Result<crate::history::Set, Error> {
        use tokio::sync::broadcast::error::RecvError;
        let mut state = self.inner.state.clone();
        let wait = async {
            loop {
                if let super::ConnectionState::Closed { code, .. } = *state.borrow_and_update() {
                    return Err(Error::Closed(code));
                }
                tokio::select! {
                    biased;
                    event = events.recv() => match event {
                        Ok(super::Event::MessagingHistorySet(set)) if set.answers(request_id, chat) => {
                            return Ok(set);
                        }
                        Ok(_) => {}
                        Err(RecvError::Lagged(n)) => return Err(Error::EventLagged(n)),
                        Err(RecvError::Closed) => return Err(Error::Closed(428)),
                    },
                    changed = state.changed() => changed.map_err(|_| Error::Closed(428))?,
                }
            }
        };
        tokio::time::timeout(limit, wait)
            .await
            .map_err(|_| Error::Timeout)?
    }
    pub async fn request_placeholder_resend(
        &self,
        key: &proto::MessageKey,
        data: Option<messages::Envelope>,
    ) -> Result<Option<String>, Error> {
        load_credentials(self.inner.store.clone()).await?.me_id()?;
        let id = key
            .id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or(messages::Error::Envelope("missing id"))?
            .to_owned();
        let requests = &self.inner.retry_requests;
        // Upstream 7.2.3 (#3142): marked before the first cache read, so a message
        // arriving meanwhile still cancels this request; an earlier request's
        // marker is left alone, and only our own is released.
        let token = requests
            .next_placeholder_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let owns = || requests.pending().get(&id) == Some(&token);
        let release = || {
            let mut pending = requests.pending();
            if pending.get(&id) == Some(&token) {
                pending.remove(&id);
            }
        };
        let marked_early = {
            let mut pending = requests.pending();
            let free = !pending.contains_key(&id);
            if free {
                pending.insert(id.clone(), token);
            }
            free
        };
        {
            let _claim = requests.placeholder_claim.lock().await;
            if requests.placeholders.get(&id).await.is_some() {
                tracing::debug!(?key, "already requested resend");
                release();
                return Ok(None);
            }
            if marked_early && !owns() {
                tracing::debug!(?key, "message received while resend requested");
                release();
                return Ok(None);
            }
            requests.pending().insert(id.clone(), token);
            requests.placeholders.set(&id, data).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        // The marker is checked on both sides of the cache read.
        let send = owns() && requests.placeholders.get(&id).await.is_some() && owns();
        release();
        if !send {
            tracing::debug!(?key, "message received while resend requested");
            return Ok(Some("RESOLVED".into()));
        }
        // Upstream master #3549: nothing is encrypted for the phone without
        // a connection. The request is dropped, and a later retry of the
        // message asks again.
        if !self.connection_open() {
            self.skip_placeholder_resend(&id).await;
            return Err(self.closed_error());
        }
        let state = Arc::downgrade(&self.inner.retry_requests);
        let expiry_id_for_skip = id.clone();
        let expiry_id = id;
        let expiry_key = key.clone();
        super::supervisor::detach("placeholder expiry", async move {
            tokio::time::sleep(Duration::from_secs(8)).await;
            if let Some(state) = state.upgrade()
                && state.placeholders.get(&expiry_id).await.is_some()
            {
                tracing::debug!(
                    key = ?expiry_key,
                    "PDO message without response after 8 seconds. Phone possibly offline"
                );
                state.placeholders.del(&expiry_id).await;
            }
        });
        // Upstream 7.2.2 (#3113): WhatsApp Web names the author by user, never by
        // device, and leaves them out of our own messages.
        let mut phone_key = key.clone();
        for jid in [&mut phone_key.remote_jid, &mut phone_key.participant] {
            *jid = jid
                .as_deref()
                .map(|jid| messages::incoming::clean_jid(Some(jid)))
                .filter(|jid| !jid.is_empty());
        }
        if phone_key.from_me == Some(true) {
            phone_key.participant = None;
        }
        let request=proto::message::PeerDataOperationRequestMessage {
            peer_data_operation_request_type:Some(proto::message::PeerDataOperationRequestType::PlaceholderMessageResend as i32),
            placeholder_message_resend_request:vec![proto::message::peer_data_operation_request_message::PlaceholderMessageResendRequest {message_key:Some(phone_key)}],..Default::default()
        };
        match Box::pin(self.send_peer_data_operation_message(request)).await {
            Ok(request_id) => Ok(Some(request_id)),
            Err(error) => {
                if matches!(error, Error::Closed(_)) {
                    self.skip_placeholder_resend(&expiry_id_for_skip).await;
                }
                Err(error)
            }
        }
    }
    /// Clears a placeholder request that found no connection, and marks
    /// its id so that a later retry asks the phone again (upstream master
    /// #3549's `skipIfClosed`).
    async fn skip_placeholder_resend(&self, id: &str) {
        let requests = &self.inner.retry_requests;
        {
            let _claim = requests.placeholder_claim.lock().await;
            requests.pending().remove(id);
            requests.placeholders.del(id).await;
        }
        requests.skip_placeholder(id);
    }
    /// Remove a pending placeholder when the original message or PDO response arrives.
    /// The optional metadata is returned for the incoming-processing layer to merge.
    pub async fn resolve_placeholder_resend(
        &self,
        id: &str,
    ) -> Result<Option<messages::Envelope>, Error> {
        let placeholders = &self.inner.retry_requests.placeholders;
        let Some(data) = placeholders.get(id).await else {
            return Ok(None);
        };
        placeholders.del(id).await;
        Ok(data)
    }
    pub async fn has_pending_placeholder_resend(&self, id: &str) -> Result<bool, Error> {
        Ok(self
            .inner
            .retry_requests
            .placeholders
            .get(id)
            .await
            .is_some())
    }
    /// Send a retry receipt, with source limits, session recreation and phone scheduling.
    /// Count/prekey state is retained after an ambiguous transport failure.
    pub async fn send_retry_request(
        &self,
        node: &crate::binary::BinaryNode,
        force_include_keys: bool,
    ) -> Result<(), Error> {
        self.send_retry_receipt(node, force_include_keys, None)
            .await
            .map(drop)
    }
    /// [`Self::send_retry_request`] for a message that came on connection
    /// `connection` ([`Self::connection_number`]): once that connection has
    /// ended, nothing is sent (upstream master #3384).
    #[doc(hidden)]
    pub async fn send_retry_request_on(
        &self,
        node: &crate::binary::BinaryNode,
        force_include_keys: bool,
        connection: u64,
    ) -> Result<(), Error> {
        self.send_retry_receipt_for(node, force_include_keys, None, None, Some(connection))
            .await
            .map(drop)
    }
    /// The number of the current connection, with which received stanzas
    /// are tagged.
    #[doc(hidden)]
    pub fn connection_number(&self) -> u64 {
        self.inner.connection_epoch.load(Ordering::Acquire)
    }
    /// `send_retry_request` with the reason the message could not be decrypted.
    /// `false` when the retry limit was reached and no receipt was sent.
    pub(super) async fn send_retry_receipt(
        &self,
        node: &crate::binary::BinaryNode,
        force_include_keys: bool,
        reason: Option<crate::retry::Reason>,
    ) -> Result<bool, Error> {
        self.send_retry_receipt_for(node, force_include_keys, reason, None, None)
            .await
    }
    /// [`Self::send_retry_receipt`] for a stanza whose decryption found it
    /// to be this kind of status (a decrypted group status post), which the
    /// stanza alone may not show.
    pub(super) async fn send_retry_receipt_for(
        &self,
        node: &crate::binary::BinaryNode,
        mut force_include_keys: bool,
        reason: Option<crate::retry::Reason>,
        status_kind: Option<messages::status::StatusKind>,
        connection: Option<u64>,
    ) -> Result<bool, Error> {
        // Upstream master #3384: the receipt is for the connection the
        // message came on, never for a later one, which may by now use the
        // pre-key IDs this one would take.
        let connection =
            connection.unwrap_or_else(|| self.inner.connection_epoch.load(Ordering::Acquire));
        if !self.connected_on(connection) {
            tracing::debug!(id = ?node.attrs.get("id"), "Connection closed, skipping retry");
            return Err(self.closed_error());
        }
        let _serial = self.inner.retry_requests.serial.lock().await;
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let me_lid = credentials
            .me
            .as_ref()
            .and_then(|m| m.lid.as_deref())
            .unwrap_or("");
        // The chat the stub was upserted under (`Config::decrypt_addons`).
        let envelope = messages::decode_node_with(
            node,
            credentials.me_id()?,
            me_lid,
            self.inner.decrypt_addons,
            self.inner.status_stanzas,
        )?;
        let status_kind = status_kind.or(envelope.status.status_kind);
        let author = envelope.author.clone();
        let timestamp = envelope.message.message_timestamp.unwrap_or(0);
        let key = envelope
            .message
            .key
            .ok_or(messages::Error::Envelope("missing key"))?;
        let id = key
            .id
            .as_deref()
            .ok_or(messages::Error::Envelope("missing id"))?;
        // Upstream 7.1.0 keys a message without a participant by its chat, then
        // by the stanza's sender, rather than by the text "undefined".
        let participant = key
            .participant
            .as_deref()
            .or(key.remote_jid.as_deref())
            .or(node.attrs.get("from").map(String::as_str))
            .unwrap_or_default();
        let composite = format!("{id}:{participant}");
        let requests = &self.inner.retry_requests;
        // Upstream master #3301 (opt-in here): continue from the message's own
        // `<enc count>` when this socket has no count for it.
        let floor = if self.inner.seed_retry_count_from_message {
            incoming_enc_retry_count(node)
        } else {
            0
        };
        let (count, first) = if let Some(manager) = &self.inner.retry_manager {
            // The stored count outlives the manager's, e.g. across a reconnect
            // (upstream 7.2.2, #3107).
            let stored = requests.count(&composite).await;
            let first = stored == 0 && manager.get_retry_count(id)? == 0;
            manager.restore_retry_count(id, stored.max(floor))?;
            let (proceed, count) = manager.try_increment(id)?;
            if !proceed {
                tracing::debug!(id, count, "reached retry limit with new retry manager");
                manager.mark_retry_failed(id)?;
                // The phone may still have a message its sender no longer
                // resends (upstream master #3301).
                self.ask_phone_for_retry(&key, node, timestamp, first)
                    .await?;
                return Ok(false);
            }
            requests.set_count(&composite, count).await;
            (count, first)
        } else {
            let (count, first) = requests.increment_from(&composite, floor).await;
            if count > self.inner.max_msg_retry_count {
                tracing::debug!(retry_count = count, id, "reached retry limit");
                self.ask_phone_for_retry(&key, node, timestamp, first)
                    .await?;
                return Ok(false);
            }
            (count, first)
        };
        let status_mode = self.inner.status_session_mode;
        if self.inner.enable_auto_session_recreation
            && count > 1
            && status_mode != messages::status::StatusSessionMode::Disabled
            && let Some(manager) = &self.inner.retry_manager
        {
            // Upstream 7.3.1 (#2904): the author's session, in the scope the
            // stanza is decrypted in, with one cooldown per account.
            let repository = self.inner.decryptor.direct.clone();
            let scope = messages::status::session_scope(node, status_mode);
            let manager = manager.clone();
            let session_jid = author.clone();
            match tokio::task::spawn_blocking(move || {
                let has_session = repository.validate_session_in(&session_jid, scope)?;
                let key = retry_session_key(&repository, &session_jid, scope)?;
                let recreate = manager.should_recreate_session(&key, has_session, None)?;
                if recreate.recreate {
                    tracing::debug!(
                        from_jid = %session_jid,
                        retry_count = count,
                        reason = ?recreate.reason,
                        "recreating session for retry"
                    );
                    repository.delete_sessions_in(&[session_jid], scope)?;
                }
                Ok::<_, Error>(recreate.recreate)
            })
            .await
            .map_err(|_| Error::Task)?
            {
                Ok(recreate) => force_include_keys |= recreate,
                Err(error) => tracing::warn!(
                    ?error,
                    from_jid = ?node.attrs.get("from"),
                    "failed to check session recreation"
                ),
            }
        } else if self.inner.enable_auto_session_recreation
            && count > 1
            && let Some(manager) = &self.inner.retry_manager
        {
            let repository = self.inner.decryptor.direct.clone();
            let from = node
                .attrs
                .get("from")
                .cloned()
                .ok_or(messages::Error::Envelope("missing from"))?;
            let manager = manager.clone();
            match tokio::task::spawn_blocking(move || {
                let has_session = repository.validate_session(&from)?;
                let recreate = manager.should_recreate_session(&from, has_session, None)?;
                if recreate.recreate {
                    // Resolves a PN to its LID first, as upstream 7.1.0.
                    repository.delete_sessions_in(&[from], Scope::Chat)?;
                }
                Ok::<_, Error>(recreate.recreate)
            })
            .await
            .map_err(|_| Error::Task)?
            {
                Ok(recreate) => force_include_keys |= recreate,
                Err(error) => tracing::warn!(
                    ?error,
                    from_jid = ?node.attrs.get("from"),
                    "failed to check session recreation"
                ),
            }
        }
        self.ask_phone_for_retry(&key, node, timestamp, first)
            .await?;
        if !self.connected_on(connection) {
            tracing::debug!(id, "Connection closed, skipping retry");
            return Err(self.closed_error());
        }
        let (reply, receiver) = oneshot::channel();
        self.inner
            .commands
            .send(Command::RetryReceipt {
                node: node.clone(),
                count,
                include_keys: count > 1 || force_include_keys,
                reason,
                status_class: self.inner.status_stanzas && status_kind.is_some(),
                connection,
                reply,
            })
            .await
            .map_err(|_| self.closed_error())?;
        receiver.await.map_err(|_| self.closed_error())??;
        tracing::info!(
            id,
            from = ?node.attrs.get("from"),
            participant = ?node.attrs.get("participant"),
            retry_count = count,
            "sent retry receipt"
        );
        Ok(true)
    }
    /// Upstream's `ws.isOpen && connection === endedConnections`: the
    /// connection that `connection` numbers is still the open one.
    pub(super) fn connected_on(&self, connection: u64) -> bool {
        self.connection_open() && self.inner.connection_epoch.load(Ordering::Acquire) == connection
    }
    /// Upstream 7.2.3 (#3142): the phone is asked once, on this socket's
    /// first retry of a message, and never for messages it can't send or
    /// that are over 14 days old. Upstream master: the first local retry,
    /// even one past the limit (#3301), or a later one when the first found
    /// no connection to ask on (#3549).
    async fn ask_phone_for_retry(
        &self,
        key: &proto::MessageKey,
        node: &crate::binary::BinaryNode,
        timestamp: u64,
        first: bool,
    ) -> Result<(), Error> {
        let Some(id) = key.id.as_deref() else {
            return Ok(());
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let requests = &self.inner.retry_requests;
        if !(first || requests.was_skipped(id))
            || messages::incoming::excluded_placeholder(node)
            || messages::incoming::placeholder_too_old(timestamp, now)
        {
            return Ok(());
        }
        requests.take_skipped(id);
        if let Some(manager) = &self.inner.retry_manager {
            let inner = Arc::downgrade(&self.inner);
            let key = key.clone();
            manager.schedule_phone_request(
                id,
                move || {
                    if let Some(inner) = inner.upgrade() {
                        super::supervisor::detach("phone request", async move {
                            match (Socket { inner })
                                .request_placeholder_resend(&key, None)
                                .await
                            {
                                Ok(request_id) => tracing::debug!(
                                    "sendRetryRequest: requested placeholder resend ({request_id:?}) for message {:?} (scheduled)",
                                    key.id
                                ),
                                Err(error) => tracing::warn!(
                                    ?error,
                                    msg_id = ?key.id,
                                    "failed to send scheduled phone request"
                                ),
                            }
                        });
                    }
                },
                None,
            )?;
        } else {
            let request_id = Box::pin(self.request_placeholder_resend(key, None)).await?;
            tracing::debug!(
                "sendRetryRequest: requested placeholder resend for message {request_id:?}"
            );
        }
        Ok(())
    }
}
/// The highest whole `count` of the message's `<enc>` children, 0 without one
/// (upstream master #3301's `getIncomingEncRetryCount`).
fn incoming_enc_retry_count(node: &crate::binary::BinaryNode) -> u64 {
    node.children("enc")
        .filter_map(|enc| enc.attrs.get("count")?.parse::<u64>().ok())
        .max()
        .unwrap_or(0)
}
/// A retry's session key in the chat scope: the address of the LID when a
/// phone number's mapping is stored (upstream master #3305's
/// `resolveCanonicalSessionId`).
pub(super) fn canonical_retry_address(
    repository: &crate::signal::direct::Repository,
    jid: &str,
) -> Result<String, Error> {
    retry_session_key(repository, jid, Scope::Chat)
}
/// The retry manager's key for a session (upstream 7.3.1): the address of
/// the account's LID when the PN's mapping is stored (never looked up on the
/// server), so a phone number and its LID share one cooldown; a status
/// session's key ends in `_status`, so the two scopes don't.
fn retry_session_key(
    repository: &crate::signal::direct::Repository,
    jid: &str,
    scope: Scope,
) -> Result<String, Error> {
    let parsed = crate::jid::Jid::parse(jid);
    let canonical = match parsed.filter(|j| j.is_pn_user() || j.is_hosted_pn_user()) {
        Some(pn) => repository
            .lid_mapping()
            .stored_lid_users(std::slice::from_ref(&pn.user))?
            .remove(&pn.user)
            .map(|lid| {
                let lid_user = lid.split('@').next().unwrap_or(&lid);
                let lid_user = lid_user.split(':').next().unwrap_or(lid_user);
                crate::jid::encode(
                    lid_user,
                    if pn.is_hosted_pn_user() {
                        "hosted.lid"
                    } else {
                        "lid"
                    },
                    pn.device.filter(|d| *d != 0),
                    None,
                )
            })
            .unwrap_or_else(|| jid.to_owned()),
        None => jid.to_owned(),
    };
    let address = crate::signal::Address::from_jid(&canonical)?.to_string();
    Ok(match scope {
        Scope::Status => format!("{address}_status"),
        Scope::Chat => address,
    })
}

#[cfg(test)]
mod tests {
    use super::{Scope, retry_session_key};
    use crate::{auth::SqliteAuthStore, signal::direct::Repository, signal::mapping::Mapping};

    /// A phone number shares its LID's cooldown once the pair is stored; the
    /// status scope has its own.
    #[test]
    fn retry_session_keys_follow_the_stored_lid() {
        let repository = Repository::new(SqliteAuthStore::in_memory().unwrap());
        let key = |jid: &str, scope| retry_session_key(&repository, jid, scope).unwrap();
        assert_eq!(key("200:1@s.whatsapp.net", Scope::Chat), "200.1");
        repository
            .lid_mapping()
            .store_mappings(&[Mapping {
                pn: "200@s.whatsapp.net".into(),
                lid: "2000@lid".into(),
            }])
            .unwrap();
        assert_eq!(key("200:1@s.whatsapp.net", Scope::Chat), "2000_1.1");
        assert_eq!(key("2000:1@lid", Scope::Chat), "2000_1.1");
        assert_eq!(key("200@s.whatsapp.net", Scope::Chat), "2000_1.0");
        assert_eq!(
            key("200:1@s.whatsapp.net", Scope::Status),
            "2000_1.1_status"
        );
        assert_eq!(key("300:1@s.whatsapp.net", Scope::Status), "300.1_status");
    }
}
