use super::{Command, Error, RelayOptions, Socket, load_credentials};
use crate::{jid, messages, proto, relay};
use std::{sync::Arc, time::Duration};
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
    placeholder_claim: tokio::sync::Mutex<()>,
    /// Makes each counter update a read and write no other update interleaves
    /// with (upstream 7.1.0's retry locks, H9).
    count_lock: tokio::sync::Mutex<()>,
}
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
            placeholder_claim: Default::default(),
            count_lock: Default::default(),
        }
    }
    pub(super) fn clear(&self) {
        if let Some(store) = &self.own_counts {
            store.clear();
        }
        if let Some(store) = &self.own_placeholders {
            store.clear();
        }
    }
    pub(super) async fn count(&self, key: &str) -> u64 {
        self.counts.get(key).await.unwrap_or(0)
    }
    /// Increments the counter and returns the new count.
    pub(super) async fn increment(&self, key: &str) -> u64 {
        let _lock = self.count_lock.lock().await;
        let count = self.count(key).await.saturating_add(1);
        self.counts.set(key, count).await;
        count
    }
    /// Stores `count`, ordered with the increments.
    pub(super) async fn set_count(&self, key: &str, count: u64) {
        let _lock = self.count_lock.lock().await;
        self.counts.set(key, count).await;
    }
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
        {
            let _claim = requests.placeholder_claim.lock().await;
            if requests.placeholders.get(&id).await.is_some() {
                tracing::debug!(?key, "already requested resend");
                return Ok(None);
            }
            requests.placeholders.set(&id, data).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        if !self.has_pending_placeholder_resend(&id).await? {
            tracing::debug!(?key, "message received while resend requested");
            return Ok(Some("RESOLVED".into()));
        }
        let state = Arc::downgrade(&self.inner.retry_requests);
        let expiry_id = id;
        let expiry_key = key.clone();
        tokio::spawn(async move {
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
        Ok(Some(
            Box::pin(self.send_peer_data_operation_message(request)).await?,
        ))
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
    /// `send_retry_request` with the reason the message could not be decrypted.
    /// `false` when the retry limit was reached and no receipt was sent.
    pub(super) async fn send_retry_receipt(
        &self,
        node: &crate::binary::BinaryNode,
        mut force_include_keys: bool,
        reason: Option<crate::retry::Reason>,
    ) -> Result<bool, Error> {
        let _serial = self.inner.retry_requests.serial.lock().await;
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let envelope = messages::decode_node(
            node,
            credentials.me_id()?,
            credentials
                .me
                .as_ref()
                .and_then(|m| m.lid.as_deref())
                .unwrap_or(""),
        )?;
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
        let count = if let Some(manager) = &self.inner.retry_manager {
            // The stored count outlives the manager's, e.g. across a reconnect
            // (upstream 7.2.2, #3107).
            manager.restore_retry_count(id, requests.count(&composite).await)?;
            let (proceed, count) = manager.try_increment(id)?;
            if !proceed {
                tracing::debug!(id, count, "reached retry limit with new retry manager");
                manager.mark_retry_failed(id)?;
                return Ok(false);
            }
            requests.set_count(&composite, count).await;
            count
        } else {
            let count = requests.increment(&composite).await;
            if count > self.inner.max_msg_retry_count {
                tracing::debug!(retry_count = count, id, "reached retry limit");
                return Ok(false);
            }
            count
        };
        if self.inner.enable_auto_session_recreation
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
                    repository.delete_sessions(&[from])?;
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
        // Upstream 7.2.3 (#3142): the phone is asked once, on the first retry, and
        // never for messages it can't send or that are over 14 days old.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        if count == 1
            && !messages::incoming::excluded_placeholder(node)
            && !messages::incoming::placeholder_too_old(timestamp, now)
        {
            if let Some(manager) = &self.inner.retry_manager {
                let inner = Arc::downgrade(&self.inner);
                let key = key.clone();
                manager.schedule_phone_request(
                    id,
                    move || {
                        if let Some(inner) = inner.upgrade() {
                            tokio::spawn(async move {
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
                let request_id = Box::pin(self.request_placeholder_resend(&key, None)).await?;
                tracing::debug!(
                    "sendRetryRequest: requested placeholder resend for message {request_id:?}"
                );
            }
        }
        let (reply, receiver) = oneshot::channel();
        self.inner
            .commands
            .send(Command::RetryReceipt {
                node: node.clone(),
                count,
                include_keys: count > 1 || force_include_keys,
                reason,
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
}
