//! Scheduled messages on the socket (upstream 7.2.4, #3163; `messages-recv.ts`): keep a
//! `conditionalRevealMessage` until its key arrives, then emit the decrypted message
//! again with its original key and the scheduled time.
use super::{Error, Event, Socket, load_credentials};
use crate::{
    binary::BinaryNode,
    jid,
    messages::{self, incoming, own},
    proto,
    scheduled::{self, Entry, Pending, RevealKey},
};

impl Socket {
    /// Before a received message is cleaned and upserted (upstream's
    /// `preProcessScheduledMessage` and the unschedule branch). Failures only warn.
    pub(super) async fn preprocess_scheduled(
        &self,
        node: &BinaryNode,
        envelope: &mut messages::Envelope,
    ) {
        let content = envelope.message.message.as_ref();
        if let Some(conditional) = content.and_then(|m| m.conditional_reveal_message.as_ref()) {
            let Some(reveal_key_id) = conditional
                .reveal_key_id
                .clone()
                .filter(|id| !id.is_empty())
            else {
                return;
            };
            if conditional.enc_iv.as_ref().is_none_or(|v| v.is_empty())
                || conditional
                    .enc_payload
                    .as_ref()
                    .is_none_or(|v| v.is_empty())
            {
                return;
            }
            let _claim = self.inner.scheduled_lock.lock().await;
            self.store_or_reveal(node, envelope, &reveal_key_id).await;
            return;
        }
        let unschedule = content
            .and_then(|m| m.protocol_message.as_ref())
            .and_then(|p| p.r#type)
            == Some(proto::message::protocol_message::Type::MessageUnschedule as i32);
        if !unschedule {
            return;
        }
        // The message won't be revealed; processing removes it like a revoke.
        let Some(meta) = scheduled::parse_meta(node) else {
            return;
        };
        let cache = &self.inner.scheduled_cache;
        let _claim = self.inner.scheduled_lock.lock().await;
        let pending = scheduled::pending_key(&meta.reveal_key_id);
        if cache.get(&pending).await.is_some() {
            cache.del(&pending).await;
        } else {
            // A reveal may have claimed it already; it checks this mark before it emits.
            cache
                .set(
                    &scheduled::cancelled_key(&meta.reveal_key_id),
                    Entry::Cancelled,
                )
                .await;
        }
    }

    async fn store_or_reveal(
        &self,
        node: &BinaryNode,
        envelope: &mut messages::Envelope,
        reveal_key_id: &str,
    ) {
        let cache = &self.inner.scheduled_cache;
        let Some(content) = envelope.message.message.as_ref() else {
            return;
        };
        let Some(conditional) = content.conditional_reveal_message.as_ref() else {
            return;
        };
        let outer_secret = content
            .message_context_info
            .as_ref()
            .and_then(|c| c.message_secret.clone())
            .filter(|s| !s.is_empty());
        let meta = scheduled::parse_meta(node).filter(|m| m.reveal_key_id == reveal_key_id);
        // A key in the stanza means you scheduled it from your phone: it is shown once posted.
        if meta.as_ref().is_none_or(|m| m.reveal_key.is_none()) {
            let orphan = scheduled::orphan_key(reveal_key_id);
            if let Some(Entry::Orphan(key)) = cache.get(&orphan).await {
                match scheduled::decrypt(
                    conditional.enc_iv.as_deref(),
                    conditional.enc_payload.as_deref(),
                    &key,
                    outer_secret.as_deref(),
                ) {
                    Ok(message) => {
                        envelope.message.message = Some(message);
                        cache.del(&orphan).await;
                        tracing::debug!(
                            key = ?envelope.message.key,
                            "revealed scheduled message with a key that arrived first"
                        );
                        return;
                    }
                    Err(error) => tracing::warn!(
                        ?error,
                        key = ?envelope.message.key,
                        "failed to decrypt scheduled message with an early reveal key"
                    ),
                }
            }
        }
        let Some(key) = envelope.message.key.clone() else {
            return;
        };
        if let Some(meta) = &meta
            && let Some(reveal_key) = meta.reveal_key
        {
            // Not upstream: a caller that outlives this socket's cache can reveal it.
            self.notify_scheduled(scheduled::Notice::Key {
                chat: key.remote_jid.clone().filter(|j| !j.is_empty()),
                reveal_key_id: reveal_key_id.to_string(),
                reveal_key: RevealKey(reveal_key),
                timestamp: meta.scheduled_timestamp,
                own: true,
            });
        }
        let pending = Pending {
            key,
            key_metadata: envelope.key_metadata.clone(),
            push_name: envelope.message.push_name.clone(),
            verified_biz_name: envelope.message.verified_biz_name.clone(),
            enc_iv: conditional.enc_iv.clone().unwrap_or_default(),
            enc_payload: conditional.enc_payload.clone().unwrap_or_default(),
            outer_message_secret: outer_secret,
            reveal_key: meta.as_ref().and_then(|m| m.reveal_key).map(|k| k.to_vec()),
            scheduled_timestamp: meta.map_or(0, |m| m.scheduled_timestamp),
        };
        cache
            .set(
                &scheduled::pending_key(reveal_key_id),
                Entry::Pending(Box::new(pending)),
            )
            .await;
    }

    /// The reveal key for someone else's scheduled message
    /// (WAWebScheduledMsgRevealNotificationHandler).
    pub(super) async fn handle_scheduled_reveal(
        &self,
        chat: Option<String>,
        reveal_key_id: String,
        reveal_key: RevealKey,
        timestamp: f64,
    ) -> Result<(), Error> {
        let cache = &self.inner.scheduled_cache;
        let pending_key = scheduled::pending_key(&reveal_key_id);
        // Claimed under the lock, so a message being stored right now either sees
        // the early key or is found here.
        let pending = {
            let _claim = self.inner.scheduled_lock.lock().await;
            let Some(Entry::Pending(pending)) = cache.get(&pending_key).await else {
                // The key can come before the message, or after a restart lost it.
                tracing::debug!(
                    reveal_key_id,
                    "keeping a reveal key with no scheduled message"
                );
                cache
                    .set(
                        &scheduled::orphan_key(&reveal_key_id),
                        Entry::Orphan(reveal_key.0.to_vec()),
                    )
                    .await;
                // Not upstream: a caller holding the placeholder can reveal it.
                self.notify_scheduled(scheduled::Notice::Key {
                    chat: chat.filter(|j| !j.is_empty()),
                    reveal_key_id,
                    reveal_key,
                    timestamp: timestamp.max(0.0) as u64,
                    own: false,
                });
                return Ok(());
            };
            // Your own scheduled messages are shown by the post notification.
            if pending.reveal_key.is_some() {
                return Ok(());
            }
            if pending.key.from_me == Some(true) || self.ignored_scheduled(&pending) {
                cache.del(&pending_key).await;
                return Ok(());
            }
            if !self
                .same_scheduled_chat(chat.as_deref(), pending.key.remote_jid.as_deref())
                .await
            {
                tracing::warn!(key = ?pending.key, "scheduled message reveal is for another chat, ignoring");
                return Ok(());
            }
            cache.del(&pending_key).await;
            pending
        };
        // toNumber(Number(st) || 0) || pending.scheduledTimestamp
        let timestamp = if timestamp != 0.0 {
            timestamp as u64
        } else {
            pending.scheduled_timestamp
        };
        self.reveal_scheduled(&reveal_key_id, *pending, &reveal_key.0, timestamp)
            .await
    }

    /// A message you scheduled from your phone was posted, or failed
    /// (WAWebScheduledMsgPostNotificationHandler).
    pub(super) async fn handle_scheduled_post(
        &self,
        reveal_key_id: String,
        status: String,
    ) -> Result<(), Error> {
        let cache = &self.inner.scheduled_cache;
        let pending_key = scheduled::pending_key(&reveal_key_id);
        // Under the lock, so a message being stored right now is found, and a posted
        // message is claimed before an unschedule can look for it.
        let pending = {
            let _claim = self.inner.scheduled_lock.lock().await;
            let pending = match cache.get(&pending_key).await {
                Some(Entry::Pending(pending)) => Some(pending),
                _ => None,
            };
            if let Some(pending) = &pending
                && status == "SUCCESS"
                && pending.reveal_key.is_some()
                && !self.ignored_scheduled(pending)
            {
                cache.del(&pending_key).await;
                if let (Some(chat), Some(id)) = (&pending.key.remote_jid, &pending.key.id) {
                    cache.del(&scheduled::sent_key(chat, id)).await;
                }
            }
            pending
        };
        let Some(pending) = pending else {
            tracing::debug!(reveal_key_id, "no scheduled message for post notification");
            // Not upstream: a caller holding your placeholder and its key can show it.
            self.notify_scheduled(scheduled::Notice::Posted {
                reveal_key_id,
                status,
            });
            return Ok(());
        };
        if self.ignored_scheduled(&pending) {
            cache.del(&pending_key).await;
            return Ok(());
        }
        if status != "SUCCESS" {
            tracing::warn!(key = ?pending.key, status, "scheduled message failed to post");
            self.inner.events.send(Event::MessagesUpdated(vec![
                crate::receipts::MessageUpdate {
                    key: pending.key.clone(),
                    status: proto::web_message_info::Status::Error,
                },
            ]))?;
            return Ok(());
        }
        // WhatsApp Web keeps a record without a key.
        let Some(reveal_key) = pending.reveal_key.clone() else {
            return Ok(());
        };
        let timestamp = pending.scheduled_timestamp;
        self.reveal_scheduled(&reveal_key_id, *pending, &reveal_key, timestamp)
            .await
    }

    /// Decrypts a held scheduled message and emits it with its original key.
    async fn reveal_scheduled(
        &self,
        reveal_key_id: &str,
        pending: Pending,
        reveal_key: &[u8],
        timestamp: u64,
    ) -> Result<(), Error> {
        let cache = &self.inner.scheduled_cache;
        let placeholder = proto::WebMessageInfo {
            key: Some(pending.key.clone()),
            message: Some(proto::Message {
                conditional_reveal_message: Some(Box::new(
                    proto::message::ConditionalRevealMessage {
                        enc_iv: Some(pending.enc_iv.clone()),
                        enc_payload: Some(pending.enc_payload.clone()),
                        ..Default::default()
                    },
                )),
                message_context_info: pending.outer_message_secret.clone().map(|secret| {
                    proto::MessageContextInfo {
                        message_secret: Some(secret),
                        ..Default::default()
                    }
                }),
                ..Default::default()
            }),
            push_name: pending.push_name.clone(),
            verified_biz_name: pending.verified_biz_name.clone(),
            ..Default::default()
        };
        let scheduled::Revealed {
            message: mut revealed,
            plain_context_info: filled,
        } = match scheduled::reveal(&placeholder, reveal_key, timestamp) {
            Ok(revealed) => revealed,
            Err(error) => {
                // WhatsApp Web drops a record it can't decrypt.
                tracing::warn!(?error, key = ?pending.key, "failed to decrypt scheduled message");
                cache.del(&scheduled::pending_key(reveal_key_id)).await;
                return Ok(());
            }
        };
        // The placeholder already went through processing (unread count, chat,
        // contact), so the revealed copy replaces its content and moves the chat to
        // the scheduled time.
        {
            let _serial = self.inner.message_lock.lock().await;
            // An unschedule handled after this reveal claimed the message.
            let cancelled = scheduled::cancelled_key(reveal_key_id);
            if cache.get(&cancelled).await.is_some() {
                cache.del(&cancelled).await;
                tracing::debug!(key = ?pending.key, "scheduled message was unscheduled before its reveal");
                return Ok(());
            }
            let credentials = load_credentials(self.inner.store.clone()).await?;
            let lid = credentials
                .me
                .as_ref()
                .and_then(|m| m.lid.as_deref())
                .unwrap_or("");
            if self.inner.decrypt_addons {
                incoming::clean_with_addons(&mut revealed, credentials.me_id()?, lid)?;
            } else {
                incoming::clean(&mut revealed, credentials.me_id()?, lid)?;
            }
            // Upstream 7.3.1: the revealed message's secret is kept.
            self.remember_secret(&revealed).await;
            let chat = jid::normalized_user(incoming::chat_id(&pending.key)?);
            // Upstream's JSON of a message whose secret was filled in.
            let context_json = filled
                .then(|| {
                    revealed
                        .message
                        .as_ref()
                        .and_then(|m| m.message_context_info.as_ref())
                        .map(|c| {
                            crate::proto_json::with_upstream_json(|| crate::proto_json::spread(c))
                        })
                })
                .flatten();
            let mut chat_update = own::ChatUpdate {
                id: chat,
                conversation_timestamp: revealed.message_timestamp.map(|t| t as f64),
                messages: Some(vec![revealed.clone()]),
                message_key_metadata: Some(Box::new(pending.key_metadata.clone())),
                ..Default::default()
            };
            if let Some(context_json) = &context_json {
                let mut messages = crate::proto_json::with_upstream_json(|| {
                    use crate::proto_json::JsonField;
                    chat_update.to_value()["messages"].take()
                });
                messages[0]["message"]["message"]["messageContextInfo"] = context_json.clone();
                chat_update.runtime_fields = Some(Box::new(
                    [("messages".to_string(), messages)].into_iter().collect(),
                ));
            }
            self.inner
                .events
                .send(Event::MessagesUpserted(own::Upsert {
                    messages: vec![revealed.clone()],
                    kind: own::UpsertKind::Notify,
                    request_id: None,
                    metadata: vec![messages::EnvelopeMetadata {
                        key_metadata: pending.key_metadata.clone(),
                        category: None,
                        retry_count: None,
                        author: String::new(),
                        sender: String::new(),
                        protobuf: false,
                        plain_context_info: filled,
                        status: Default::default(),
                    }],
                    metadata_indices: vec![],
                    runtime_fields: vec![],
                    receipt: Default::default(),
                }))?;
            self.inner
                .events
                .send(Event::ChatsUpdated(vec![chat_update]))?;
        }
        cache.del(&scheduled::pending_key(reveal_key_id)).await;
        Ok(())
    }

    fn notify_scheduled(&self, notice: scheduled::Notice) {
        if let Err(error) = self.inner.events.send(Event::ScheduledMessage(notice)) {
            tracing::warn!(?error, "failed to emit a scheduled message notice");
        }
    }

    /// The reveal and post notifications come from the server, so the chat is checked here.
    fn ignored_scheduled(&self, pending: &Pending) -> bool {
        pending
            .key
            .remote_jid
            .as_deref()
            .filter(|j| !j.is_empty())
            .is_some_and(|j| self.inner.should_ignore_jid.test(j))
    }

    /// WhatsApp Web compares users by LID, since one side can be a phone number.
    async fn same_scheduled_chat(&self, notification: Option<&str>, pending: Option<&str>) -> bool {
        let Some(pending) = pending.filter(|p| !p.is_empty()) else {
            return true;
        };
        let Some(notification) = notification.filter(|n| !n.is_empty()) else {
            return false;
        };
        let (a, b) = (
            jid::normalized_user(notification),
            jid::normalized_user(pending),
        );
        if a == b {
            return true;
        }
        let user = |j: &str| jid::Jid::parse(j).is_some_and(|j| j.is_pn_user() || j.is_lid_user());
        if !user(&a) || !user(&b) {
            return false;
        }
        let mapping = self.inner.decryptor.direct.lid_mapping();
        let to_lid = |j: &str| -> Option<String> {
            if jid::Jid::parse(j).is_some_and(|j| j.is_lid_user()) {
                Some(j.to_owned())
            } else {
                mapping.get_lid_for_pn(j).ok().flatten()
            }
        };
        match (to_lid(&a), to_lid(&b)) {
            (Some(x), Some(y)) => jid::normalized_user(&x) == jid::normalized_user(&y),
            _ => false,
        }
    }
}

// Send side (upstream 7.2.4, #3165, 2b634a3c).
impl Socket {
    /// Keeps a scheduled message this socket sent, so its post notification
    /// shows it and it can be unscheduled. Stored before the send, so a post
    /// that comes with the ack finds it.
    pub(super) async fn remember_scheduled(
        &self,
        key: &proto::MessageKey,
        sent: &scheduled::Encrypted,
        timestamp: u64,
    ) {
        let pending = Pending {
            key: proto::MessageKey {
                remote_jid: key.remote_jid.clone(),
                from_me: Some(true),
                id: key.id.clone(),
                participant: key.participant.clone(),
            },
            // Upstream #3615: the key names this socket's device.
            key_metadata: messages::KeyMetadata {
                device: super::load_credentials(self.inner.store.clone())
                    .await
                    .ok()
                    .and_then(|c| c.me_id().ok().and_then(jid::Jid::parse))
                    .and_then(|j| j.device),
                ..Default::default()
            },
            push_name: None,
            verified_biz_name: None,
            enc_iv: sent.enc_iv.to_vec(),
            enc_payload: sent.enc_payload.clone(),
            outer_message_secret: Some(sent.message_secret.clone()),
            reveal_key: Some(sent.reveal_key.to_vec()),
            scheduled_timestamp: timestamp,
        };
        let cache = &self.inner.scheduled_cache;
        cache
            .set(
                &scheduled::pending_key(&sent.reveal_key_id),
                Entry::Pending(Box::new(pending)),
            )
            .await;
        if let (Some(chat), Some(id)) = (&key.remote_jid, &key.id) {
            cache
                .set(
                    &scheduled::sent_key(chat, id),
                    Entry::Sent(sent.reveal_key_id.clone()),
                )
                .await;
        }
    }

    pub(super) async fn forget_scheduled(&self, key: &proto::MessageKey, reveal_key_id: &str) {
        let cache = &self.inner.scheduled_cache;
        cache.del(&scheduled::pending_key(reveal_key_id)).await;
        if let (Some(chat), Some(id)) = (&key.remote_jid, &key.id) {
            cache.del(&scheduled::sent_key(chat, id)).await;
        }
    }

    /// Not upstream: tells the caller the key of a message this socket
    /// scheduled, as it is told for one scheduled from the phone, so it can be
    /// revealed after a restart (`decrypt_scheduled`).
    pub(super) fn announce_scheduled(
        &self,
        key: &proto::MessageKey,
        sent: &scheduled::Encrypted,
        timestamp: u64,
    ) {
        self.notify_scheduled(scheduled::Notice::Key {
            chat: key.remote_jid.clone().filter(|j| !j.is_empty()),
            reveal_key_id: sent.reveal_key_id.clone(),
            reveal_key: RevealKey(sent.reveal_key),
            timestamp,
            own: true,
        });
    }

    /// Cancels a message this socket scheduled, before it is posted
    /// (WAWebScheduledMsgUnscheduleDirectSend): a `MESSAGE_UNSCHEDULE` protocol
    /// message with `edit="7"` and `<meta type="scheduled_message"><key rkid/>`,
    /// then `messages.update` removing it like a revoke.
    pub async fn unschedule_message(
        &self,
        jid: &str,
        key: &proto::MessageKey,
    ) -> Result<(), Error> {
        let id = key.id.clone().filter(|id| !id.is_empty()).ok_or_else(|| {
            scheduled::SendError::Invalid("The scheduled message key needs an id".into())
        })?;
        let cache = &self.inner.scheduled_cache;
        let sent_key = scheduled::sent_key(jid, &id);
        let Some(Entry::Sent(reveal_key_id)) = cache.get(&sent_key).await else {
            return Err(scheduled::SendError::NotFound.into());
        };
        // Once posted, the record is gone and the message can only be deleted.
        if !matches!(
            cache.get(&scheduled::pending_key(&reveal_key_id)).await,
            Some(Entry::Pending(_))
        ) {
            cache.del(&sent_key).await;
            return Err(scheduled::SendError::Gone.into());
        }
        let target = proto::MessageKey {
            remote_jid: Some(jid.to_owned()),
            from_me: Some(true),
            id: Some(id),
            participant: key.participant.clone().filter(|p| !p.is_empty()),
        };
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        let mut stanza = crate::relay::StanzaOptions::default();
        stanza
            .additional_attributes
            .insert("edit".into(), "7".into());
        stanza
            .additional_nodes
            .push(scheduled::meta_node(&reveal_key_id, None));
        // Kept out of the caller's stack frame, as in send_message.
        Box::pin(self.relay_message(
            jid,
            proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    key: Some(target.clone()),
                    r#type: Some(proto::message::protocol_message::Type::MessageUnschedule as i32),
                    ..Default::default()
                })),
                ..Default::default()
            },
            super::relay::RelayOptions {
                message_id: Some(crate::messages::generate_id_v2(Some(credentials.me_id()?))?),
                stanza,
                ..Default::default()
            },
        ))
        .await?;
        self.forget_scheduled(&target, &reveal_key_id).await;
        let mut runtime_fields = serde_json::Map::new();
        runtime_fields.insert("message".into(), serde_json::Value::Null);
        self.inner
            .events
            .send(Event::MessageUpdates(vec![crate::messages::own::Update {
                key: target,
                key_metadata: None,
                info: proto::WebMessageInfo {
                    message_stub_type: Some(proto::web_message_info::StubType::Revoke as i32),
                    ..Default::default()
                },
                runtime_fields,
            }]))?;
        Ok(())
    }
}
