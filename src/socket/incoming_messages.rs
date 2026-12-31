use super::{Error, Event, Inner, Socket, load_credentials};
use crate::{
    binary::BinaryNode,
    jid,
    messages::{
        self,
        incoming::{self, Plan},
        own,
    },
};
use std::{
    sync::{Arc, atomic::Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
impl Socket {
    /// Update delivery receipt activity (matching upstream's connection isOnline state).
    pub fn set_active_receipts(&self, active: bool) {
        self.inner.active_receipts.store(active, Ordering::Relaxed);
    }
    /// A decrypted message is here: its pending phone requests are cancelled, our
    /// own `peer` messages excepted (upstream 7.2.3, #3142).
    fn message_arrived(&self, id: &str, category: Option<&str>) -> Result<(), Error> {
        if category == Some("peer") {
            return Ok(());
        }
        if let Some(manager) = &self.inner.retry_manager {
            manager.cancel_pending_phone_request(id)?;
        }
        let requests = &self.inner.retry_requests;
        if requests.has_pending_placeholder(id) {
            // The message is here, so its delivery never waits for the cache.
            requests.cancel_placeholder(id);
        }
        Ok(())
    }
    /// Upstream's `ws.isOpen`: the connection hasn't closed.
    pub(super) fn connection_open(&self) -> bool {
        !matches!(self.state(), super::ConnectionState::Closed { .. })
    }
    /// Decrypt and process a stanza once. Disable Config::process_messages when
    /// dispatching raw Node events manually; explicit decryption consumes counters.
    pub async fn handle_message(&self, node: &BinaryNode) -> Result<(), Error> {
        self.handle_message_from(node, None).await
    }
    /// [`Self::handle_message`] for a stanza that came on `connection`
    /// (`None`: handed in by the caller, never left to the server).
    pub(super) async fn handle_message_from(
        &self,
        node: &BinaryNode,
        connection: Option<u64>,
    ) -> Result<(), Error> {
        let _serial = self.inner.message_lock.lock().await;
        // Upstream master #3414: a message whose connection ended before its
        // turn is neither decrypted nor answered, so the server sends it again.
        if connection
            .is_some_and(|connection| self.inner.left_to_server(node, connection, Stage::Turn))
        {
            tracing::debug!(
                msg_id = ?node.attrs.get("id"),
                "connection ended before the message was processed"
            );
            return Ok(());
        }
        let open = self.inner.open_messages.begin(connection);
        let mut acked = false;
        let result = self
            .incoming_message_work(node, &mut acked, &open, connection)
            .await;
        drop(open);
        if let Err(error) = &result {
            tracing::error!(?error, "error in handling message");
        }
        if result.is_err()
            && !acked
            && self.connection_open()
            && let Err(error) = self.send_message_ack(node, Some(500)).await
        {
            tracing::error!(?error, "failed to ack message after error");
        }
        result
    }
    async fn incoming_message_work(
        &self,
        node: &BinaryNode,
        acked: &mut bool,
        open: &OpenMessage<'_>,
        connection: Option<u64>,
    ) -> Result<(), Error> {
        // Upstream 7.3.1's `handleStatus`: a `<status>` stanza comes from
        // status@broadcast, a group or a channel, or is refused unread.
        if node.tag == "status"
            && !node.attrs.get("from").is_some_and(|from| {
                from == "status@broadcast"
                    || from.ends_with("@g.us")
                    || from.ends_with("@newsletter")
            })
        {
            *acked = true;
            return self.send_message_ack(node, Some(487)).await;
        }
        if node
            .child("enc")
            .is_some_and(|n| n.attrs.get("type").is_some_and(|t| t == "msmsg"))
        {
            if self.inner.decrypt_addons {
                return self.handle_bot_message(node, acked).await;
            }
            *acked = true;
            return self.send_message_ack(node, Some(495)).await;
        }
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let decoder = self.inner.decryptor.clone();
        let message_node = node.clone();
        let auth = credentials.clone();
        let options = self.inner.decrypt_options();
        let inner = self.inner.clone();
        let decrypted = tokio::task::spawn_blocking(move || {
            // Upstream master #3564: no key is used up for a message whose
            // connection ended meanwhile; the server sends it again.
            if connection.is_some_and(|connection| {
                inner.left_to_server(&message_node, connection, Stage::Decryption)
            }) {
                return Ok(None);
            }
            let me = auth.me_id()?;
            let lid = auth
                .me
                .as_ref()
                .and_then(|m| m.lid.as_deref())
                .unwrap_or("");
            let envelope = messages::decode_node_with(&message_node, me, lid, options.bot_chat)?;
            // Upstream 7.2.4: usernames are learned from the decoded key,
            // before mappings are stored and the content decrypted.
            let usernames = envelope
                .message
                .key
                .as_ref()
                .map(|key| crate::username::message_key_usernames(key, &envelope.key_metadata));
            // Receive-level mappings apply to plaintext as well as encrypted content.
            let alt = envelope
                .key_metadata
                .participant_alt
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(envelope
                    .key_metadata
                    .remote_jid_alt
                    .as_deref()
                    .filter(|s| !s.is_empty()));
            if let Some(alt) = alt {
                let key = envelope
                    .message
                    .key
                    .as_ref()
                    .ok_or(messages::Error::Envelope("missing received key"))?;
                let primary = key
                    .participant
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or(key.remote_jid.as_deref())
                    .ok_or(messages::Error::Envelope("missing mapping address"))?;
                let mapping = decoder.direct.lid_mapping();
                // Upstream master #3647, in both directions: the sender's
                // sessions are moved from the number to the LID on every
                // such message, also when the pair is already stored (a
                // session can still be under the number), and the pair is
                // stored after the move, so a stored pair that differs is
                // replaced and a redelivery of an interrupted move tries it
                // again (#3267; a hosted LID is a LID too). #3547: a failed
                // move of a sender whose pair was already stored doesn't end
                // the message, as another device can still have a usable
                // session at the LID; for any other sender it does. Upstream
                // remembers a move per sender device for the connection, so
                // it can skip the next one; nothing is skipped here.
                let (pn, lid) = if messages::is_lid_address(alt) {
                    (primary, alt)
                } else {
                    (alt, primary)
                };
                let existing = if messages::is_lid_address(alt) {
                    mapping.get_pn_for_lid(alt)?
                } else {
                    mapping.get_lid_for_pn(alt)?
                };
                let known = existing.is_some_and(|other| same_address(&other, primary));
                match decoder.direct.migrate_session(pn, lid) {
                    Ok(_) => mapping.store_mappings(&[crate::signal::mapping::Mapping {
                        lid: lid.into(),
                        pn: pn.into(),
                    }])?,
                    Err(error) if known => {
                        tracing::warn!(?error, "failed to move sessions of a known sender");
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            Ok::<_, Error>(Some((
                usernames,
                messages::decrypt_node_with(&message_node, me, lid, decoder.as_ref(), options),
            )))
        })
        .await
        .map_err(|_| Error::Task)??;
        let Some((usernames, decrypted)) = decrypted else {
            tracing::debug!(
                msg_id = ?node.attrs.get("id"),
                "connection ended before the message was decrypted"
            );
            return Ok(());
        };
        if let Some(usernames) = usernames {
            self.learn_usernames(usernames);
        }
        let mut decrypted = decrypted?;
        let inbox_seq = decrypted.inbox_seq;
        for error in &decrypted.mapping_errors {
            tracing::warn!(?error, "Failed to store LID mapping");
        }
        for error in &decrypted.distribution_errors {
            tracing::error!(
                ?error,
                key = ?decrypted.envelope.message.key,
                "failed to process sender key distribution message"
            );
        }
        let envelope = &mut decrypted.envelope;
        let key = envelope
            .message
            .key
            .as_ref()
            .ok_or(messages::Error::Envelope("missing received key"))?
            .clone();
        if self.inner.emit_raw_messages {
            for bytes in std::mem::take(&mut decrypted.raw) {
                let _ = self
                    .inner
                    .events
                    .send(Event::RawMessage(messages::RawMessage {
                        key: key.clone(),
                        bytes: bytes.into(),
                    }));
            }
        }
        let remote = key
            .remote_jid
            .as_deref()
            .ok_or(messages::Error::Envelope("missing received chat"))?;
        let id = key
            .id
            .as_deref()
            .ok_or(messages::Error::Envelope("missing received id"))?;
        // Received messages must not go into the retry cache (upstream 7.0.2,
        // GHSA-mchp-4q3r-rw7m): it answers retry receipts by re-sending the cached
        // message from this account, so a forged retry receipt could get a received
        // message re-sent under our identity. Sent ones are cached in relay.
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_secs();
        // Upstream master #3271: a message WhatsApp keeps off linked devices
        // is upserted as a stub naming the reason, acked without asking the phone.
        let plan = incoming::withheld_plan(envelope, node).unwrap_or_else(|| {
            incoming::plan_statuses(
                envelope,
                node,
                self.inner.active_receipts.load(Ordering::Relaxed),
                now,
                false,
            )
        });
        let mut wanted_history = None;
        match plan {
            Plan::Drop { nack } => {
                *acked = true;
                self.send_message_ack(node, nack).await?;
                // Never published, so the durable inbox forgets it.
                if let Some(seq) = inbox_seq {
                    self.forget_from_inbox(seq).await;
                }
                return Ok(());
            }
            Plan::Retry => {
                // Nothing was read, so nothing is missed when the server
                // sends it again: the close needn't wait for this one.
                open.release();
                // Upstream master #3384: the connection the message came on.
                // Once it has ended, even one that is open again sends no
                // receipt and no ack, so the server sends the message again.
                let connection = connection
                    .unwrap_or_else(|| self.inner.connection_epoch.load(Ordering::Acquire));
                let closed = || !self.connected_on(connection);
                let mut sent = false;
                if !closed() {
                    match Box::pin(self.send_retry_receipt_for(
                        node,
                        node.child("enc").is_none(),
                        decrypted.retry_reason,
                        envelope.status.status_kind,
                        Some(connection),
                    ))
                    .await
                    {
                        Ok(receipt) => sent = receipt,
                        Err(error) => tracing::error!(?error, "Failed to send retry"),
                    }
                }
                if !self.inner.retry_request_delay.is_zero() {
                    tokio::time::sleep(self.inner.retry_request_delay).await;
                }
                *acked = true;
                // The receipt already answers the stanza: WhatsApp Web sends
                // nothing after it (upstream 7.2.2, #3113). Without one, a
                // plain ack (upstream 7.3.0, 9cb5a16c) keeps the server from
                // redelivering the message.
                if !sent && !closed() {
                    self.send_message_ack(node, None).await?;
                }
            }
            Plan::SenderDrop(reason) => {
                envelope.message.message_stub_parameters =
                    vec![incoming::NO_MESSAGE.into(), reason.into()];
                *acked = true;
                self.send_message_ack(node, None).await?;
            }
            Plan::Stub => {
                *acked = true;
                self.send_message_ack(node, None).await?;
            }
            Plan::Withheld { reason, view_once } => {
                if view_once {
                    envelope.key_metadata.is_view_once = true;
                }
                envelope.message.message_stub_parameters =
                    vec![incoming::NO_MESSAGE.into(), reason];
                *acked = true;
                self.send_message_ack(node, None).await?;
            }
            Plan::Placeholder => {
                let socket = self.clone();
                let key = key.clone();
                let data = envelope.clone();
                super::supervisor::detach("placeholder resend", async move {
                    match socket.request_placeholder_resend(&key, Some(data)).await {
                        Ok(Some(request_id)) if request_id != "RESOLVED" => {
                            tracing::debug!(
                                msg_id = ?key.id,
                                request_id,
                                "requested placeholder resend for unavailable message"
                            );
                            let _ = socket.inner.events.send(Event::MessageStubsUpdated(vec![
                                incoming::StubUpdate {
                                    key,
                                    parameters: vec![incoming::NO_MESSAGE.into(), request_id],
                                },
                            ]));
                        }
                        Err(error) => tracing::warn!(
                            ?error,
                            msg_id = ?key.id,
                            "failed to request placeholder resend for unavailable message"
                        ),
                        _ => {}
                    }
                });
                *acked = true;
                self.send_message_ack(node, None).await?;
            }
            Plan::Newsletter => {
                self.message_arrived(id, envelope.category.as_deref())?;
                *acked = true;
                self.send_message_ack(node, None).await?;
            }
            Plan::Delivery {
                kind,
                participant,
                history,
            } => {
                self.message_arrived(id, envelope.category.as_deref())?;
                // Upstream master #3604: before the receipt, after which the
                // server doesn't send it again.
                if history {
                    wanted_history = self.receive_history(envelope).await;
                }
                *acked = true;
                // Upstream 7.2.3 (#3143): a failed receipt never drops a message that
                // decrypted; the same ciphertext can't be decrypted again.
                // Upstream 7.3.1 (WAWebDeliveryReceiptClassUtils): personal and
                // channel statuses, and group statuses flagged on the stanza.
                let class = (matches!(
                    envelope.status.status_kind,
                    Some(
                        messages::status::StatusKind::Personal
                            | messages::status::StatusKind::Channel
                    )
                ) || messages::status::is_group_status_stanza(node))
                .then_some("status");
                if let Err(error) = self
                    .send_receipt_with_class(
                        remote,
                        participant.as_deref(),
                        &[id.into()],
                        kind,
                        class,
                    )
                    .await
                {
                    tracing::error!(?error, msg_id = id, "failed to send delivery receipt");
                    if self.connection_open()
                        && let Err(error) = self.send_message_ack(node, None).await
                    {
                        tracing::error!(?error, "failed to ack message without receipt");
                    }
                }
                if history {
                    // Its download can take long.
                    open.release();
                }
                // Upstream master #3604: a chunk that is processed gets this
                // receipt when it is finished.
                if history
                    && wanted_history != Some(true)
                    && let Err(error) = self
                        .send_receipt(
                            &jid::normalized_user(remote),
                            None,
                            &[id.into()],
                            Some(crate::receipts::Type::HistorySync),
                        )
                        .await
                {
                    tracing::error!(?error, msg_id = id, "failed to send history sync receipt");
                }
            }
        }
        if wanted_history == Some(true) {
            let message = envelope.message.clone();
            return self
                .process_history(
                    &message,
                    false,
                    self.deliver_published(node, envelope, &credentials, inbox_seq, false),
                )
                .await;
        }
        // Asked once: an unwanted chunk isn't asked about again.
        let unwanted = (wanted_history == Some(false))
            .then(|| self.unwanted_history(&envelope.message))
            .flatten();
        let result = self
            .deliver(node, envelope, &credentials, inbox_seq, false)
            .await;
        if let Some(id) = unwanted
            && let Ok(mut chunks) = self.inner.history_chunks.lock()
        {
            chunks.remove(&id);
        }
        result
    }
    /// What happens to a received message once it is decrypted and answered:
    /// scheduled-message handling, cleanup, the recent-message cache, then
    /// `messages.upsert` and the processing that follows it.
    pub(super) async fn deliver(
        &self,
        node: &BinaryNode,
        envelope: &mut messages::Envelope,
        credentials: &crate::auth::Credentials,
        inbox_seq: Option<i64>,
        replay: bool,
    ) -> Result<(), Error> {
        self.deliver_published(node, envelope, credentials, inbox_seq, replay)
            .await
            .map(|_| ())
    }
    /// [`Self::deliver`]; `Ok(false)` for a redelivered copy that reached no
    /// caller.
    pub(super) async fn deliver_published(
        &self,
        node: &BinaryNode,
        envelope: &mut messages::Envelope,
        credentials: &crate::auth::Credentials,
        inbox_seq: Option<i64>,
        replay: bool,
    ) -> Result<bool, Error> {
        let key = envelope
            .message
            .key
            .as_ref()
            .ok_or(messages::Error::Envelope("missing received key"))?;
        let remote = key
            .remote_jid
            .clone()
            .ok_or(messages::Error::Envelope("missing received chat"))?;
        let id = key
            .id
            .clone()
            .ok_or(messages::Error::Envelope("missing received id"))?;
        let (remote, id) = (remote.as_str(), id.as_str());
        // Upstream 7.2.4 (#3163): keep a scheduled message for its reveal key, or
        // reveal it now if the key came first; an unschedule cancels it.
        self.preprocess_scheduled(node, envelope).await;
        let clean = if self.inner.decrypt_addons {
            incoming::clean_with_addons
        } else {
            incoming::clean
        };
        let cleaned = clean(
            &mut envelope.message,
            credentials.me_id()?,
            credentials
                .me
                .as_ref()
                .and_then(|m| m.lid.as_deref())
                .unwrap_or(""),
        );
        if let Some(manager) = &self.inner.retry_manager
            && let Some(content) = &envelope.message.message
        {
            manager.update_recent_message(remote, id, content.clone())?;
        }
        cleaned?;
        // Durable inbox: the event's receipt deletes the kept row once the
        // caller lets the event go. Marked delivered first, so a confirmation
        // racing this can't leave the mark behind; held, so a failed publish
        // keeps the row.
        let receipt = match inbox_seq {
            Some(seq) => {
                self.delivered_from_inbox(seq).await;
                self.receipt(seq)
            }
            None => own::Receipt::default(),
        };
        let held = receipt.hold();
        let kind = if node.attrs.get("offline").is_some_and(|s| !s.is_empty()) {
            own::UpsertKind::Append
        } else {
            own::UpsertKind::Notify
        };
        let metadata = Some(messages::EnvelopeMetadata::from(&*envelope));
        // A replay from the durable inbox is this message's own first
        // delivery to a caller, so it is never dropped as a redelivery.
        let published = if replay {
            self.publish_message_as(&envelope.message, metadata, kind, true, receipt)
                .await
                .map(|()| true)
        } else {
            self.publish_inbound_as(&envelope.message, metadata, kind, receipt)
                .await
        };
        match &published {
            Ok(true) => {
                held.confirm();
                if let Some(seq) = inbox_seq {
                    self.published_from_inbox(seq).await;
                }
                self.maybe_auto_import_group_history(
                    &envelope.message,
                    credentials.me_id()?,
                    credentials.me.as_ref().and_then(|m| m.lid.as_deref()),
                );
            }
            // Upstream master #3116: a redelivered copy reaches no caller;
            // its own kept row goes.
            Ok(false) => {
                held.confirm();
                if let Some(seq) = inbox_seq {
                    self.forget_from_inbox(seq).await;
                }
            }
            Err(_) => {
                drop(held);
                if let Some(seq) = inbox_seq {
                    self.undelivered_in_inbox(seq).await;
                }
            }
        }
        published
    }
}
pub(super) fn spawn_worker(
    inner: &Arc<Inner>,
    mut receiver: super::queue::Receiver<super::dispatch::OnlineNode>,
) {
    let weak = Arc::downgrade(inner);
    super::supervisor::spawn(super::supervisor::commands(inner), "message", async move {
        while let Some(online) = receiver.recv().await {
            let super::dispatch::OnlineNode {
                node,
                scope,
                connection,
            } = online;
            let _scope = scope;
            let Some(inner) = weak.upgrade() else { break };
            if let Err(error) = (Socket { inner })
                .handle_message_from(&node, Some(connection))
                .await
            {
                tracing::debug!(?error, "incoming message handling failed");
            }
        }
    });
}

/// Upstream's `sameAddress`: both LIDs (hosted ones included, its
/// `isLidJid`) or both not, and the same user.
fn same_address(a: &str, b: &str) -> bool {
    let lid = |j: &jid::Jid| j.is_lid_user() || j.is_hosted_lid_user();
    match (jid::Jid::parse(a), jid::Jid::parse(b)) {
        (Some(a), Some(b)) => lid(&a) == lid(&b) && a.user == b.user,
        _ => false,
    }
}

#[cfg(test)]
mod same_address_tests {
    #[test]
    fn same_address_tells_a_lid_from_a_number_with_the_same_digits() {
        assert!(super::same_address("200@lid", "200:3@lid"));
        assert!(super::same_address("200@hosted.lid", "200@lid"));
        assert!(!super::same_address("200@lid", "200@s.whatsapp.net"));
        assert!(!super::same_address("200@lid", "300@lid"));
        assert!(!super::same_address("", "200@lid"));
    }
}

/// Upstream master #3414's `openMessages`: messages being handled, by the
/// connection they came on, so that its end can wait for them (at most two
/// seconds) and their events reach the caller before the close.
#[derive(Default)]
pub(super) struct OpenMessages {
    counts: std::sync::Mutex<std::collections::HashMap<u64, usize>>,
    changed: tokio::sync::Notify,
}
impl OpenMessages {
    pub(super) const MAX_WAIT: std::time::Duration = std::time::Duration::from_secs(2);
    fn add(&self, connection: u64) {
        *self
            .counts
            .lock()
            .expect("open messages")
            .entry(connection)
            .or_default() += 1;
    }
    fn remove(&self, connection: u64) {
        let mut counts = self.counts.lock().expect("open messages");
        if let Some(count) = counts.get_mut(&connection) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&connection);
            }
        }
        drop(counts);
        self.changed.notify_waiters();
    }
    fn begin(&self, connection: Option<u64>) -> OpenMessage<'_> {
        if let Some(connection) = connection {
            self.add(connection);
        }
        OpenMessage {
            messages: self,
            connection: std::sync::Mutex::new(connection),
        }
    }
    pub(super) fn any(&self, connection: u64) -> bool {
        self.counts
            .lock()
            .expect("open messages")
            .contains_key(&connection)
    }
    /// Until no message of `connection` is open.
    pub(super) async fn finished(&self, connection: u64) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.any(connection) {
                return;
            }
            changed.await;
        }
    }
}
/// One open message; it is closed when released or dropped.
pub(super) struct OpenMessage<'a> {
    messages: &'a OpenMessages,
    connection: std::sync::Mutex<Option<u64>>,
}
impl OpenMessage<'_> {
    /// The connection's end needn't wait for this message any more.
    pub(super) fn release(&self) {
        if let Some(connection) = self.connection.lock().expect("open message").take() {
            self.messages.remove(connection);
        }
    }
}
impl Drop for OpenMessage<'_> {
    fn drop(&mut self) {
        self.release();
    }
}
/// For tests outside the crate: a message held open on the current
/// connection until dropped, as one being handled is.
#[doc(hidden)]
pub struct HeldOpenMessage {
    inner: Arc<Inner>,
    connection: u64,
}
impl Drop for HeldOpenMessage {
    fn drop(&mut self) {
        self.inner.open_messages.remove(self.connection);
    }
}
impl Socket {
    #[doc(hidden)]
    pub fn hold_open_message(&self) -> HeldOpenMessage {
        let connection = self.inner.connection_epoch.load(Ordering::Acquire);
        self.inner.open_messages.add(connection);
        HeldOpenMessage {
            inner: self.inner.clone(),
            connection,
        }
    }
}
/// Where a stanza of an ended connection is looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stage {
    /// Still in the offline queue (upstream's `offlineNodeProcessor.clear`).
    Queued,
    /// A message at its turn (upstream master #3414's `isLeftToServer`).
    Turn,
    /// A message about to be decrypted (upstream master #3564's
    /// `isLeftToNextSocket`).
    Decryption,
}
impl Inner {
    /// Upstream master #3414/#3564: whether a stanza that came on
    /// `connection` is left for the server to send again. It is once that
    /// connection has ended, but never a channel post (WA Web fetches missing
    /// posts itself, so the server isn't counted on). After a logout the
    /// server sends nothing again: the offline queue is still cleared, and a
    /// message at its turn is left on a socket made with `Socket::connect`
    /// (upstream's `autoConnect`: the app may be deleting the auth state), but
    /// read on one made with `Socket::new`; a message about to be decrypted
    /// is read on both.
    pub(super) fn left_to_server(&self, node: &BinaryNode, connection: u64, stage: Stage) -> bool {
        let logged_out = || {
            i64::try_from(connection)
                .is_ok_and(|c| c <= self.logged_out_through.load(Ordering::Acquire))
        };
        connection != self.connection_epoch.load(Ordering::Acquire)
            && !node
                .attrs
                .get("from")
                .is_some_and(|from| from.ends_with("@newsletter"))
            && match stage {
                Stage::Queued => true,
                Stage::Turn => !self.lifecycle.managed || !logged_out(),
                Stage::Decryption => !logged_out(),
            }
    }
}

#[cfg(test)]
mod open_messages_tests {
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn a_close_waits_for_the_open_messages_of_its_connection() {
        let messages = super::OpenMessages::default();
        let first = messages.begin(Some(1));
        let second = messages.begin(Some(1));
        let other = messages.begin(Some(2));
        let unseen = messages.begin(None);
        assert!(messages.any(1));
        let wait = || tokio::time::timeout(Duration::from_millis(10), messages.finished(1));
        first.release();
        first.release();
        assert!(wait().await.is_err());
        drop(second);
        assert!(wait().await.is_ok());
        assert!(!messages.any(1));
        assert!(messages.any(2));
        drop((other, unseen));
        assert!(!messages.any(2));
    }
}
