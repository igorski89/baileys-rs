//! Posting to channels as upstream 7.3.1 does, behind `Config::channel_posts`
//! (track 6): acknowledgement tracking per (channel, message ID) (7.1.1 row
//! 11), the publish of posts, edits, deletes (row 10) and reactions (7.2.3
//! row 15). The stanzas themselves are built in `crate::channels`.
use super::{ConnectionState, Error, Event, SendOptions, Socket};
use crate::{
    binary::BinaryNode,
    channels::{self, Mutation, Upload},
    jid::Jid,
    messages::{generation, own},
    proto, relay,
};
use indexmap::IndexMap;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{sync::watch, time::Instant};

pub(super) type Key = (String, String);
/// Upstream's `messageAckKey`: a chat without its device, a channel as it is.
fn ack_key(jid: &str, id: &str) -> Key {
    let chat = if Jid::parse(jid).is_some_and(|j| j.is_newsletter()) {
        jid.to_owned()
    } else {
        crate::jid::normalized_user(jid)
    };
    (chat, id.to_owned())
}

/// Acknowledgements waited for (upstream's `pendingMessageAcks`): channel
/// sends with `Config::channel_posts`, and chat sends, which only an
/// associated message waits for; and the server IDs of recent posts.
#[derive(Default)]
pub(super) struct Acks {
    pending: HashMap<Key, Arc<Pending>>,
    server_ids: channels::ServerIds,
}
pub(super) struct Pending {
    /// An edit, delete or reaction: its sender waits for the ACK.
    mutation: bool,
    outcome: watch::Sender<Option<Outcome>>,
    /// Callers waiting; retention does not end the entry while one is.
    waiters: AtomicUsize,
    /// Upstream's retention, twice the query timeout.
    deadline: Instant,
    /// With `Config::send_to_missed_devices`: what a `phash` in the ack
    /// sends again (upstream master #3483's `onOtherDevices`).
    missed: std::sync::Mutex<Option<super::relay::MissedSend>>,
}
impl Pending {
    pub(super) fn set_missed(&self, send: super::relay::MissedSend) {
        if let Ok(mut missed) = self.missed.lock() {
            *missed = Some(send);
        }
    }
}
#[derive(Clone, Debug)]
enum Outcome {
    Ack(BinaryNode),
    Expired,
}
impl Pending {
    fn finish(&self, outcome: Outcome) {
        self.outcome.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(outcome);
            true
        });
    }
    fn finished(&self) -> bool {
        self.outcome.borrow().is_some()
    }
}
impl Acks {
    /// The entry for `key`, ending one whose retention ran out with nobody waiting.
    fn live(&mut self, key: &Key) -> Option<Arc<Pending>> {
        let pending = self.pending.get(key)?.clone();
        if pending.finished()
            || (pending.deadline <= Instant::now() && pending.waiters.load(Ordering::SeqCst) == 0)
        {
            pending.finish(Outcome::Expired);
            self.pending.remove(key);
            return None;
        }
        Some(pending)
    }
    /// Ends every entry whose retention ran out with nobody waiting.
    fn prune(&mut self) {
        let now = Instant::now();
        self.pending.retain(|_, pending| {
            let over = pending.finished()
                || (pending.deadline <= now && pending.waiters.load(Ordering::SeqCst) == 0);
            if over {
                pending.finish(Outcome::Expired);
            }
            !over
        });
    }
    /// The number of entries, for tests of the retention.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.pending.len()
    }
    fn remove(&mut self, key: &Key, pending: &Arc<Pending>) {
        if self
            .pending
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, pending))
        {
            self.pending.remove(key);
        }
    }
}

/// What a channel send checked before generating the message.
#[derive(Debug, Default)]
pub(super) struct Plan {
    /// An edit or delete, with the post's message ID.
    mutation: Option<(Mutation, String)>,
    /// A reaction's server ID, and the ID of the post it belongs to.
    reaction: Option<(String, Option<String>)>,
}
impl Plan {
    /// An edit or delete of a post (upstream's `newsletterTargetId`).
    pub(super) fn is_mutation(&self) -> bool {
        self.mutation.is_some()
    }
}
/// How one channel stanza is published.
#[derive(Default)]
pub(super) struct Publish<'a> {
    pub mutation: Option<Mutation>,
    pub subscriber_only: bool,
    pub upload: Option<&'a Upload>,
    pub additional_attributes: IndexMap<String, String>,
    pub reaction: Option<(String, Option<String>)>,
    pub retry: bool,
}

impl Socket {
    fn channel_acks(&self) -> Result<std::sync::MutexGuard<'_, Acks>, Error> {
        self.inner.channel_acks.lock().map_err(|_| Error::Task)
    }
    /// The server ID a post got in its publish ACK, while this socket
    /// remembers it (the last 1024 posts). A sent post's key cannot carry it
    /// (`MessageKey` has no such field); it also comes in the
    /// `messages.update` for the ACK. Only with `Config::channel_posts`.
    pub fn channel_server_id(&self, channel: &str, message_id: &str) -> Option<String> {
        self.channel_acks()
            .ok()?
            .server_ids
            .get(channel, message_id)
    }
    /// Upstream's checks of a channel edit, delete or reaction, before the
    /// message is generated (so nothing is uploaded for a refused one).
    pub(super) fn channel_plan(
        &self,
        destination: &str,
        content: &generation::Content,
        modifiers: &generation::Modifiers,
        options: &SendOptions,
    ) -> Result<Plan, Error> {
        let given = options
            .target_server_id
            .as_deref()
            .filter(|id| !id.is_empty());
        let mut plan = Plan::default();
        let target = match content {
            generation::Content::Delete(key) => Some((Mutation::Revoke, key)),
            _ => modifiers.edit.as_ref().map(|key| (Mutation::Edit, key)),
        };
        if let Some((mutation, key)) = target {
            if channels::other_chat(key.remote_jid.as_deref(), destination) {
                return Err(channels::Error::MutationChannel.into());
            }
            let Some(id) = key.id.clone().filter(|id| !id.is_empty()) else {
                return Err(channels::Error::MutationId.into());
            };
            if mutation == Mutation::Revoke
                && given.is_none()
                && self
                    .channel_acks()?
                    .server_ids
                    .get(destination, &id)
                    .is_none()
            {
                return Err(channels::Error::DeleteServerId.into());
            }
            plan.mutation = Some((mutation, id));
        }
        if let generation::Content::Reaction(reaction) = content {
            let key = reaction.key.as_ref();
            if channels::other_chat(key.and_then(|k| k.remote_jid.as_deref()), destination) {
                return Err(channels::Error::ReactionChannel.into());
            }
            let target = key.and_then(|k| k.id.clone()).filter(|id| !id.is_empty());
            let server_id = match given {
                Some(id) => Some(id.to_owned()),
                None => match &target {
                    Some(id) => self.channel_acks()?.server_ids.get(destination, id),
                    None => None,
                },
            };
            let Some(server_id) = server_id else {
                return Err(channels::Error::ReactionServerId.into());
            };
            plan.reaction = Some((server_id, target));
        }
        Ok(plan)
    }
    /// The rest of `send_message` for a channel: an edit or delete goes out
    /// under the post's ID with the edited content (or nothing), anything
    /// else as a post or a reaction.
    pub(super) async fn send_channel_message(
        &self,
        destination: &str,
        mut full: proto::WebMessageInfo,
        plan: Plan,
        options: &SendOptions,
        upload: Option<Upload>,
        additional_attributes: IndexMap<String, String>,
    ) -> Result<proto::WebMessageInfo, Error> {
        if let Some((mutation, target)) = plan.mutation {
            let message = match mutation {
                Mutation::Revoke => proto::Message::default(),
                Mutation::Edit => full
                    .message
                    .as_ref()
                    .and_then(|m| m.protocol_message.as_ref())
                    .and_then(|p| p.edited_message.as_deref())
                    .cloned()
                    .ok_or(generation::Error::InvalidContent)?,
            };
            Box::pin(self.publish_channel(
                destination,
                message,
                &target,
                Publish {
                    mutation: Some(mutation),
                    subscriber_only: options.newsletter_subscriber_only,
                    ..Default::default()
                },
            ))
            .await?;
            return Ok(full);
        }
        let id = full
            .key
            .as_ref()
            .and_then(|k| k.id.clone())
            .ok_or(generation::Error::InvalidContent)?;
        let acked = Box::pin(
            self.publish_channel(
                destination,
                full.message
                    .clone()
                    .ok_or(generation::Error::InvalidContent)?,
                &id,
                Publish {
                    subscriber_only: options.newsletter_subscriber_only,
                    upload: upload.as_ref(),
                    reaction: plan.reaction,
                    // A pin's `edit="2"`, as upstream passes its attributes on.
                    additional_attributes,
                    ..Default::default()
                },
            ),
        )
        .await?;
        if acked {
            full.status = Some(proto::web_message_info::Status::ServerAck as i32);
        }
        Ok(full)
    }
    /// Upstream 7.3.1's newsletter branch of `relayMessage`. True when the
    /// server has accepted it: a reaction (it waits), or a post whose ACK
    /// with a server ID came while it was sent.
    pub(super) async fn publish_channel(
        &self,
        destination: &str,
        message: proto::Message,
        id: &str,
        publish: Publish<'_>,
    ) -> Result<bool, Error> {
        if !Jid::parse(destination).is_some_and(|jid| jid.is_newsletter()) {
            return Err(relay::Error::Recipient.into());
        }
        if !publish.retry {
            self.remember_sent_secret(destination, id, &message).await;
        }
        let mut attributes = publish.additional_attributes;
        if publish.retry {
            attributes.insert("device_fanout".into(), "false".into());
        }
        let patched = if publish.mutation == Some(Mutation::Revoke) {
            proto::Message::default()
        } else {
            let patch = self.inner.patch_message_before_sending.clone();
            match tokio::task::spawn_blocking(move || patch.apply(&message, Some(&[])))
                .await
                .map_err(|_| Error::Task)??
            {
                relay::Patch::Shared(message) => *message,
                // An array patch is encoded as an object with no protobuf fields.
                relay::Patch::PerRecipient(_) => Default::default(),
            }
        };
        let normalized = relay::normalize(Some(&patched)).unwrap_or(&patched);
        if publish.mutation.is_none()
            && let Some(reaction) = &normalized.reaction_message
        {
            let key = reaction.key.as_ref();
            if channels::other_chat(key.and_then(|k| k.remote_jid.as_deref()), destination) {
                return Err(channels::Error::ReactionChannel.into());
            }
            let target = key.and_then(|k| k.id.as_deref());
            // The patch hook may change the target, so a saved server ID only
            // applies to the original one.
            let saved = publish
                .reaction
                .as_ref()
                .filter(|(_, original)| original.as_deref() == target)
                .map(|(server_id, _)| server_id.clone());
            let server_id = match saved {
                Some(id) => Some(id),
                None => match target {
                    Some(target) => self.channel_acks()?.server_ids.get(destination, target),
                    None => None,
                },
            };
            let Some(server_id) = server_id else {
                return Err(channels::Error::ReactionServerId.into());
            };
            let stanza = channels::reaction_stanza(
                destination,
                id,
                &server_id,
                reaction.text.as_deref(),
                &attributes,
            );
            tracing::debug!(
                msg_id = id,
                server_id,
                "sending newsletter reaction to {destination}"
            );
            self.send_with_channel_ack(stanza, true).await?;
            return Ok(true);
        }
        let stanza = channels::post_stanza(channels::Post {
            destination,
            id,
            patched: &patched,
            mutation: publish.mutation,
            subscriber_only: publish.subscriber_only,
            upload: publish.upload,
            additional_attributes: &attributes,
        });
        tracing::debug!(msg_id = id, "sending newsletter message to {destination}");
        let server_id = self
            .send_with_channel_ack(stanza, publish.mutation.is_some())
            .await?;
        Ok(server_id.is_some())
    }
    /// Upstream's `sendWithAckTracking` for a channel stanza: an edit, delete
    /// or reaction waits for its ACK (and first for a post's publish ACK
    /// still outstanding under the same ID); a post does not. Returns the
    /// server ID of an ACK that came while the stanza was sent.
    async fn send_with_channel_ack(
        &self,
        stanza: BinaryNode,
        mutation: bool,
    ) -> Result<Option<String>, Error> {
        let jid = stanza.attrs.get("to").cloned().unwrap_or_default();
        let key: Key = (jid, stanza.attrs.get("id").cloned().unwrap_or_default());
        if mutation {
            let publish = self.channel_acks()?.live(&key).filter(|p| !p.mutation);
            if let Some(publish) = publish {
                self.wait_for_channel_ack(&key, publish).await?;
            }
        }
        let pending = {
            let mut acks = self.channel_acks()?;
            if acks.live(&key).is_some() {
                return Err(channels::Error::Pending.into());
            }
            if !mutation {
                acks.server_ids.remove(&key.0, &key.1);
            }
            // Upstream ends each entry on a timer; here the ones whose
            // retention ran out go whenever another send starts.
            acks.prune();
            let pending = Arc::new(Pending {
                mutation,
                outcome: watch::channel(None).0,
                waiters: AtomicUsize::new(0),
                deadline: Instant::now() + self.inner.query_timeout * 2,
                missed: Default::default(),
            });
            acks.pending.insert(key.clone(), pending.clone());
            pending
        };
        let sent = {
            let _serial = self.inner.relay_lock.lock().await;
            self.send_node(stanza).await
        };
        let result = match sent {
            Ok(()) if mutation => self.wait_for_channel_ack(&key, pending.clone()).await,
            other => other,
        };
        if let Err(error) = result {
            // A timed-out edit or delete keeps its entry, so a second one
            // waits (409) until a late ACK or the retention ends.
            let retain = mutation && matches!(error, Error::Channel(channels::Error::Timeout));
            if !retain {
                pending.finish(Outcome::Expired);
                self.channel_acks()?.remove(&key, &pending);
            }
            return Err(error);
        }
        // Only the ACK this send captured, even if the ID was used again since.
        Ok(match pending.outcome.borrow().as_ref() {
            Some(Outcome::Ack(ack))
                if !ack.attrs.contains_key("error") && ack.child("error").is_none() =>
            {
                ack.attrs.get("server_id").cloned()
            }
            _ => None,
        })
    }
    /// Upstream's `waitForAck`: the query timeout (408), a closed connection
    /// (428), or the ACK, which fails on an error.
    async fn wait_for_channel_ack(&self, key: &Key, pending: Arc<Pending>) -> Result<(), Error> {
        match self.wait_pending(key, pending).await? {
            Outcome::Ack(ack) => {
                ack.assert_error_free().map_err(relay::Error::from)?;
                if let Some(error) = ack.attrs.get("error") {
                    let status = error.parse::<u16>().ok().filter(|s| *s != 0).unwrap_or(502);
                    return Err(channels::Error::Rejected { status }.into());
                }
                Ok(())
            }
            Outcome::Expired => Err(channels::Error::Timeout.into()),
        }
    }
    /// The outcome of a tracked send, waited for with the query timeout
    /// (`Outcome::Expired` when it runs out) or until the connection closes
    /// (428). A waiter keeps the entry past its retention.
    async fn wait_pending(&self, key: &Key, pending: Arc<Pending>) -> Result<Outcome, Error> {
        pending.waiters.fetch_add(1, Ordering::SeqCst);
        let mut outcome = pending.outcome.subscribe();
        let mut state = self.inner.state.clone();
        let result = tokio::select! {
            result = tokio::time::timeout(
                self.inner.query_timeout,
                outcome.wait_for(Option::is_some),
            ) => match result {
                Err(_) => Ok(Outcome::Expired),
                Ok(Ok(value)) => Ok(value.clone().unwrap_or(Outcome::Expired)),
                Ok(Err(_)) => Err(Error::Closed(428)),
            },
            () = closed(&mut state) => Err(Error::Closed(428)),
        };
        if pending.waiters.fetch_sub(1, Ordering::SeqCst) == 1
            && pending.deadline <= Instant::now()
            && !pending.finished()
        {
            pending.finish(Outcome::Expired);
            self.channel_acks()?.remove(key, &pending);
        }
        result
    }
    /// Upstream 7.3.1's tracking of a chat send (`sendWithAckTracking` with
    /// `trackParentAck`), so that a message associated with it can wait for
    /// its ACK (7.1.1 row 12). Nothing on the wire changes. None when a send
    /// with this ID still waits for its own ACK: that entry stays.
    pub(super) fn track_chat_send(
        &self,
        to: &str,
        id: &str,
    ) -> Result<Option<(Key, Arc<Pending>)>, Error> {
        let key = ack_key(to, id);
        let mut acks = self.channel_acks()?;
        // Upstream ends each entry on a timer; here the ones whose retention
        // ran out go whenever another send starts.
        acks.prune();
        if acks.live(&key).is_some() {
            return Ok(None);
        }
        let pending = Arc::new(Pending {
            mutation: false,
            outcome: watch::channel(None).0,
            waiters: AtomicUsize::new(0),
            deadline: Instant::now() + self.inner.query_timeout * 2,
            missed: Default::default(),
        });
        acks.pending.insert(key.clone(), pending.clone());
        Ok(Some((key, pending)))
    }
    /// A tracked chat send that failed: its entry ends, as upstream's does.
    pub(super) fn untrack_chat_send(&self, key: &Key, pending: &Arc<Pending>) {
        pending.finish(Outcome::Expired);
        if let Ok(mut acks) = self.channel_acks() {
            acks.remove(key, pending);
        }
    }
    /// Upstream's `handleMessageAck` for a chat: an ACK without `edit` ends
    /// the tracked send it answers. The caller goes on to its error, if any.
    pub(super) fn handle_chat_ack(&self, node: &BinaryNode) -> Result<(), Error> {
        let (Some(from), Some(id)) = (node.attrs.get("from"), node.attrs.get("id")) else {
            return Ok(());
        };
        if node.attrs.contains_key("edit") {
            return Ok(());
        }
        let key = ack_key(from, id);
        let mut acks = self.channel_acks()?;
        let Some(pending) = acks.live(&key) else {
            return Ok(());
        };
        pending.finish(Outcome::Ack(node.clone()));
        acks.remove(&key, &pending);
        drop(acks);
        self.send_to_missed_on_phash(node, &pending);
        Ok(())
    }
    /// Upstream master #3483: an ack without an error that carries a
    /// `phash` says the server knows devices the send didn't go to. Runs
    /// once per send, whichever way its ack came.
    pub(super) fn send_to_missed_on_phash(&self, node: &BinaryNode, pending: &Pending) {
        let missed = pending.missed.lock().ok().and_then(|mut m| m.take());
        if let (Some(send), Some(hash)) = (
            missed,
            node.attrs.get("phash").filter(|h| !h.is_empty()).cloned(),
        ) && !node.attrs.contains_key("error")
            && node.child("error").is_none()
        {
            let socket = self.clone();
            super::supervisor::detach("send to missed devices", async move {
                if let Err(error) = socket.send_to_missed_devices(send, &hash).await {
                    tracing::warn!(?error, "could not send to the devices a message missed");
                }
            });
        }
    }
    /// Upstream master #3483 (WAWebSendUserMsgJob, WAWebResendUserMsg): looks
    /// both device lists up again, at most once a minute per chat and hash,
    /// and sends the message to the devices it missed.
    pub(super) async fn send_to_missed_devices(
        &self,
        send: super::relay::MissedSend,
        hash: &str,
    ) -> Result<(), Error> {
        {
            let mut refreshes = self.inner.missed_device_refreshes.lock().await;
            let now = std::time::Instant::now();
            refreshes.retain(|_, (_, until)| *until > now);
            // The same hash means the same devices: messages that get it
            // share a lookup, which isn't repeated while the lists differ.
            if refreshes
                .get(&send.destination)
                .is_none_or(|(known, _)| known != hash)
            {
                refreshes.insert(
                    send.destination.clone(),
                    (hash.to_owned(), now + std::time::Duration::from_secs(60)),
                );
                if let Err(error) = self.get_usync_devices(&send.users, false, false).await {
                    refreshes.remove(&send.destination);
                    return Err(error);
                }
            }
        }
        // Each message has its own missed devices.
        let mut seen = std::collections::HashSet::new();
        let missed: Vec<_> = self
            .get_usync_devices(&send.users, true, false)
            .await?
            .into_iter()
            .filter(|device| seen.insert(device.jid.clone()) && !send.sent_to.contains(&device.jid))
            .collect();
        {
            let mut state = self.inner.relay_state.lock().map_err(|_| Error::Task)?;
            if missed.is_empty() || state.revoked.contains(&send.id) {
                return Ok(());
            }
            state
                .sent_to_missed
                .insert(ack_key(&send.destination, &send.id));
        }
        tracing::debug!(
            jid = %send.destination,
            devices = ?missed.iter().map(|d| &d.jid).collect::<Vec<_>>(),
            "sending the message to devices it missed"
        );
        Box::pin(self.relay_message_with(
            &send.destination,
            send.message,
            send.options,
            None,
            Some(missed),
        ))
        .await?;
        Ok(())
    }
    /// Upstream master #3483: an error ack for a message that was sent
    /// again to devices it missed; the server had accepted it before.
    pub(super) fn sent_to_missed(&self, node: &BinaryNode) -> bool {
        let (Some(from), Some(id)) = (node.attrs.get("from"), node.attrs.get("id")) else {
            return false;
        };
        self.inner
            .relay_state
            .lock()
            .is_ok_and(|state| state.sent_to_missed.contains(&ack_key(from, id)))
    }
    /// Upstream 7.3.1: an associated message waits for the ACK of a parent
    /// this socket sent and is still waiting for. It fails when the ACK
    /// carries an error (`relay::Error::Rejected`, the ACK's code), does not
    /// come within the query timeout (`Error::Timeout`, 408) or the
    /// connection closes (428).
    pub(super) async fn wait_for_parent_ack(
        &self,
        destination: &str,
        parent: &proto::MessageKey,
    ) -> Result<(), Error> {
        let Some(id) = parent.id.as_deref().filter(|id| !id.is_empty()) else {
            return Ok(());
        };
        let chat = parent.remote_jid.as_deref().unwrap_or(destination);
        let key = ack_key(chat, id);
        let pending = self.channel_acks()?.live(&key).filter(|p| !p.mutation);
        let Some(pending) = pending else {
            return Ok(());
        };
        match self.wait_pending(&key, pending).await? {
            Outcome::Ack(ack) => {
                ack.assert_error_free().map_err(relay::Error::from)?;
                if let Some(error) = ack.attrs.get("error") {
                    let status = error.parse::<u16>().ok().filter(|s| *s != 0).unwrap_or(502);
                    return Err(relay::Error::Rejected { status }.into());
                }
                Ok(())
            }
            Outcome::Expired => Err(Error::Timeout),
        }
    }
    /// Upstream's `handleMessageAck` for a channel: the ACK ends the send
    /// waiting for it. An edit's, delete's or reaction's ACK ends there (an
    /// error one does not mark the post as failed); a post's with a server
    /// ID is remembered and emitted as `messages.update`. False when the
    /// caller should still handle an error ACK.
    pub(super) fn handle_channel_ack(&self, node: &BinaryNode) -> Result<bool, Error> {
        let (Some(from), Some(id)) = (node.attrs.get("from"), node.attrs.get("id")) else {
            return Ok(false);
        };
        let key: Key = (from.clone(), id.clone());
        let mutation_ack = node
            .attrs
            .get("edit")
            .is_some_and(|e| matches!(e.as_str(), "3" | "7" | "8"));
        let mut acks = self.channel_acks()?;
        let pending = acks.live(&key);
        let pending_mutation = pending.as_ref().is_some_and(|p| p.mutation);
        if let Some(pending) = pending.filter(|_| !mutation_ack || pending_mutation) {
            pending.finish(Outcome::Ack(node.clone()));
            acks.remove(&key, &pending);
        }
        // Edits and deletes reuse the post's ID, but their ACK only ends them.
        if mutation_ack || pending_mutation {
            return Ok(true);
        }
        if node.attrs.get("error").is_some_and(|e| !e.is_empty()) {
            return Ok(false);
        }
        let Some(server_id) = node.attrs.get("server_id").filter(|s| !s.is_empty()) else {
            return Ok(true);
        };
        acks.server_ids.set(from, id, server_id);
        drop(acks);
        let key = proto::MessageKey {
            remote_jid: Some(from.clone()),
            from_me: Some(true),
            id: Some(id.clone()),
            participant: None,
        };
        let mut runtime_fields = serde_json::Map::new();
        runtime_fields.insert(
            "key".into(),
            serde_json::json!({
                "remoteJid": from,
                "fromMe": true,
                "id": id,
                "server_id": server_id,
            }),
        );
        self.inner
            .events
            .send(Event::MessageUpdates(vec![own::Update {
                key,
                key_metadata: None,
                info: proto::WebMessageInfo {
                    status: Some(proto::web_message_info::Status::ServerAck as i32),
                    ..Default::default()
                },
                runtime_fields,
            }]))?;
        Ok(true)
    }
}

/// Resolves once the connection has closed.
async fn closed(state: &mut watch::Receiver<ConnectionState>) {
    loop {
        if matches!(*state.borrow_and_update(), ConnectionState::Closed { .. }) {
            return;
        }
        if state.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(deadline: Instant, waiters: usize) -> Arc<Pending> {
        Arc::new(Pending {
            mutation: false,
            outcome: watch::channel(None).0,
            waiters: AtomicUsize::new(waiters),
            deadline,
            missed: Default::default(),
        })
    }

    /// A post whose ACK never comes is dropped once its retention ran out,
    /// unless someone still waits for it (upstream's retention timer).
    #[tokio::test]
    async fn expired_entries_are_pruned() {
        let mut acks = Acks::default();
        let past = Instant::now() - std::time::Duration::from_secs(1);
        let future = Instant::now() + std::time::Duration::from_secs(60);
        let expired = entry(past, 0);
        acks.pending
            .insert(("c".into(), "old".into()), expired.clone());
        acks.pending
            .insert(("c".into(), "waited".into()), entry(past, 1));
        acks.pending
            .insert(("c".into(), "live".into()), entry(future, 0));
        acks.prune();
        assert_eq!(acks.len(), 2);
        assert!(expired.finished());
        assert!(acks.live(&("c".into(), "live".into())).is_some());
        assert!(acks.live(&("c".into(), "waited".into())).is_some());
    }
}
