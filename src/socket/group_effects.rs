use super::{Command, Error, Event, Socket};
use crate::auth::Contact;
use crate::{
    auth::Credentials,
    jid,
    messages::{self, KeyMetadata, group_effects, own},
    proto,
};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
/// Messages whose effects were applied in the last ten minutes, by id, chat
/// and author: upstream 7.1.0's idempotency cache (M8) with 7.2.0's exemption
/// for messages that could not be decrypted (#3028). Since upstream master
/// #3116 a received stanza claims its key before `messages.upsert`, so a
/// redelivered copy reaches no caller; a sender can reuse an id in another
/// chat, so the chat is part of the key. It lives as long as the socket, as
/// upstream's `processedMessageCache`.
#[derive(Default)]
pub(super) struct ProcessedMessages(Mutex<HashMap<String, Instant>>);
impl ProcessedMessages {
    const TTL: Duration = Duration::from_secs(600);
    /// `None` when the message was processed before; otherwise the key now
    /// marked, if any.
    pub(super) fn begin(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<&KeyMetadata>,
        me: &str,
    ) -> Option<Option<String>> {
        let Some(id) = message
            .key
            .as_ref()
            .and_then(|key| key.id.as_deref())
            .filter(|id| !id.is_empty())
        else {
            return Some(None);
        };
        let author = messages::key_author(message.key.as_ref(), metadata, me);
        let chat = message
            .key
            .as_ref()
            .and_then(|key| key.remote_jid.as_deref())
            .unwrap_or("");
        let key = format!("{id}:{chat}:{author}");
        let now = Instant::now();
        let mut seen = self.0.lock().expect("processed messages");
        seen.retain(|_, marked| now.duration_since(*marked) < Self::TTL);
        if seen.contains_key(&key) {
            tracing::debug!(msg_id = id, sender = author, "skipping redelivered message");
            return None;
        }
        // A decrypt-failure stub is not the message: the sender resends it under
        // the same id after our retry receipt, and that copy must be processed.
        if message.message_stub_type == Some(proto::web_message_info::StubType::Ciphertext as i32) {
            return Some(None);
        }
        seen.insert(key.clone(), now);
        Some(Some(key))
    }
    /// Lets a redelivery of a message whose processing failed try again.
    pub(super) fn forget(&self, key: &str) {
        self.0.lock().expect("processed messages").remove(key);
    }
    fn clear(&self) {
        self.0.lock().expect("processed messages").clear();
    }
}
impl Socket {
    /// Lets messages processed on this connection be processed again. For tests
    /// that replay many cases with the same message ids.
    #[doc(hidden)]
    pub fn forget_processed_messages(&self) {
        self.inner.processed_messages.clear();
    }
    pub(super) fn process_group_effects(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<&KeyMetadata>,
        credentials: &Credentials,
        effects: &mut own::Effects,
    ) -> Result<(), Error> {
        let had_chat = effects.chat.is_some();
        let mut chat = effects.chat.take().unwrap_or(own::ChatUpdate {
            id: jid::normalized_user(messages::incoming::chat_id(
                message
                    .key
                    .as_ref()
                    .ok_or(messages::Error::Envelope("missing group key"))?,
            )?),
            ..Default::default()
        });
        group_effects::process(
            message,
            metadata,
            credentials.me_id()?,
            credentials.me.as_ref().and_then(|me| me.lid.as_deref()),
            &mut chat,
            |event| {
                let _ = self.inner.events.send(Event::GroupEffects(vec![event]));
            },
        )?;
        if had_chat || chat.name.is_some() || chat.description.is_some() || chat.read_only.is_some()
        {
            effects.chat = Some(chat);
        }
        Ok(())
    }
    /// Upsert a parsed notification/history envelope and apply supported effects.
    /// Recovered PDO messages retain their separate direct-emission semantics.
    pub async fn upsert_message(
        &self,
        envelope: &messages::Envelope,
        kind: own::UpsertKind,
    ) -> Result<(), Error> {
        let _serial = self.inner.message_lock.lock().await;
        self.publish_message(
            &envelope.message,
            Some(messages::EnvelopeMetadata::from(envelope)),
            kind,
        )
        .await
    }
    pub(super) async fn publish_message(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<messages::EnvelopeMetadata>,
        kind: own::UpsertKind,
    ) -> Result<(), Error> {
        self.publish_message_as(message, metadata, kind, false, own::Receipt::default())
            .await
    }
    /// [`Self::publish_message`], as [`Event::MessagesReplayed`] when `replay`.
    pub(super) async fn publish_message_as(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<messages::EnvelopeMetadata>,
        kind: own::UpsertKind,
        replay: bool,
        receipt: own::Receipt,
    ) -> Result<(), Error> {
        self.with_buffered_events(Box::pin(
            self.publish_message_inner(message, metadata, kind, replay, receipt, None),
        ))
        .await
    }
    /// Publish our own sent message (`emitOwnMessage`). Upstream master
    /// #3615 (`messages-send.ts:3351`): its key names this socket's device.
    /// The message stays a protobufjs `WebMessageInfo` (`protobuf`), so the
    /// device is in the typed metadata only, not in the key's JSON. The
    /// device comes from the credentials the publish loads anyway.
    pub(super) async fn publish_own_message(
        &self,
        message: &proto::WebMessageInfo,
    ) -> Result<(), Error> {
        self.with_buffered_events(Box::pin(async {
            let credentials = super::load_credentials(self.inner.store.clone()).await?;
            let metadata = own_message_metadata(message, &credentials);
            self.publish_message_with(
                message,
                metadata,
                own::UpsertKind::Append,
                false,
                own::Receipt::default(),
                None,
                credentials,
            )
            .await
        }))
        .await
    }
    /// Upstream master #3116's `upsertInboundMessage`: a message from a
    /// received stanza claims its key first, and a redelivered copy is
    /// neither upserted nor processed again (`Ok(false)`). A stub without
    /// content is never claimed, nor a decrypt-failure stub, whose resent
    /// copy must still go through. The claim is released when the publish
    /// fails, so a redelivery can try again.
    pub(super) async fn publish_inbound_as(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<messages::EnvelopeMetadata>,
        kind: own::UpsertKind,
        receipt: own::Receipt,
    ) -> Result<bool, Error> {
        let claimed = if message.message.is_some() {
            let me = super::load_credentials(self.inner.store.clone())
                .await?
                .me_id()?
                .to_owned();
            match self.inner.processed_messages.begin(
                message,
                metadata.as_ref().map(|m| &m.key_metadata),
                &me,
            ) {
                Some(key) => Some(key),
                None => return Ok(false),
            }
        } else {
            None
        };
        let key = claimed.clone().flatten();
        let result = self
            .with_buffered_events(Box::pin(
                self.publish_message_inner(message, metadata, kind, false, receipt, claimed),
            ))
            .await;
        if result.is_err()
            && let Some(key) = key
        {
            self.inner.processed_messages.forget(&key);
        }
        result.map(|()| true)
    }
    async fn publish_message_inner(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<messages::EnvelopeMetadata>,
        kind: own::UpsertKind,
        replay: bool,
        receipt: own::Receipt,
        claimed: Option<Option<String>>,
    ) -> Result<(), Error> {
        let credentials = super::load_credentials(self.inner.store.clone()).await?;
        self.publish_message_with(
            message,
            metadata,
            kind,
            replay,
            receipt,
            claimed,
            credentials,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn publish_message_with(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<messages::EnvelopeMetadata>,
        kind: own::UpsertKind,
        replay: bool,
        receipt: own::Receipt,
        claimed: Option<Option<String>>,
        credentials: Credentials,
    ) -> Result<(), Error> {
        let upsert = own::Upsert {
            messages: vec![message.clone()],
            kind,
            request_id: None,
            metadata: metadata.iter().cloned().collect(),
            metadata_indices: vec![],
            runtime_fields: vec![],
            receipt,
        };
        // Upstream master #3604: a chunk resumed after a login was upserted
        // by the login that received it.
        let chunk = self.history_chunk(message);
        if !chunk.as_ref().is_some_and(|c| c.resumed) {
            self.inner.events.send(if replay {
                Event::MessagesReplayed(upsert)
            } else {
                Event::MessagesUpserted(upsert)
            })?;
        }
        // Rust-only: a durable-inbox replay of a chunk the credentials keep
        // or recorded is only published; it claims nothing, so the kept
        // chunk's resume still processes it (see `pending_history.rs`).
        if chunk.as_ref().is_some_and(|c| c.publish_only) {
            return Ok(());
        }
        if let Some(name) = message.push_name.as_ref().filter(|s| !s.is_empty()) {
            let key = message
                .key
                .as_ref()
                .ok_or(messages::Error::Envelope("missing upsert key"))?;
            if key.from_me != Some(true) {
                let target = key
                    .participant
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or(key.remote_jid.as_deref())
                    .unwrap_or("");
                self.inner
                    .events
                    .send(Event::ContactsUpdated(vec![Contact {
                        id: jid::normalized_user(target),
                        notify: Some(name.clone()),
                        verified_name: message.verified_biz_name.clone(),
                        ..Default::default()
                    }]))?;
            } else {
                let (reply, response) = oneshot::channel();
                self.inner
                    .commands
                    .send(Command::PushName {
                        name: name.clone(),
                        reply,
                    })
                    .await
                    .map_err(|_| Error::Closed(428))?;
                response.await.map_err(|_| Error::Closed(428))??;
            }
        }
        let history_notification = crate::history::notification(message.message.as_ref());
        // Upstream master #3604: a received chunk was asked about once,
        // before its receipt.
        let history_eligible = history_notification.as_ref().is_some_and(|notification| {
            chunk.as_ref().map_or_else(
                || self.inner.history_policy.should_process(notification),
                |c| c.wanted,
            )
        });
        if let Some(notification) = &history_notification {
            self.inner
                .events
                .history_notification(notification, history_eligible);
        }
        // Upstream master #3286: an answer to one of our own requests is not
        // the initial sync. #3273: only our own phone sends history.
        let from_me = message
            .key
            .as_ref()
            .is_some_and(|k| k.from_me == Some(true));
        if from_me
            && history_notification
                .as_ref()
                .is_some_and(|n| !crate::history::is_on_demand(n.sync_type))
            && self
                .inner
                .events
                .initial_history(history_eligible, credentials.account_sync_counter)?
        {
            let socket = self.clone();
            super::supervisor::detach("background app-state sync", async move {
                socket.sync_app_state_in_background().await;
            });
        }
        if history_eligible && self.initial_sync_phase() == super::initial_sync::Phase::Syncing {
            let sync_socket = self.clone();
            let mut sync =
                tokio::spawn(
                    async move { sync_socket.run_admitted_initial_app_state_sync().await },
                );
            let process_socket = self.clone();
            let process_message = message.clone();
            let process_metadata = metadata.clone();
            let process_credentials = credentials.clone();
            let process_claimed = claimed.clone();
            let mut processing = tokio::spawn(async move {
                process_socket
                    .process_published_message(
                        &process_message,
                        process_metadata.as_ref(),
                        &process_credentials,
                        history_eligible,
                        kind,
                        process_claimed,
                    )
                    .await
            });
            // Promise.all rejects at the first error while the other promise
            // continues. Dropped JoinHandles detach their tasks rather than abort.
            tokio::select! {
                result=&mut sync=>{result.map_err(|_|Error::Task)??;processing.await.map_err(|_|Error::Task)??;},
                result=&mut processing=>{result.map_err(|_|Error::Task)??;sync.await.map_err(|_|Error::Task)??;},
            }
        } else {
            self.process_published_message(
                message,
                metadata.as_ref(),
                &credentials,
                history_eligible,
                kind,
                claimed,
            )
            .await?;
        }
        if message
            .message
            .as_ref()
            .and_then(|m| m.protocol_message.as_ref())
            .is_some_and(|p| p.app_state_sync_key_share.is_some())
            && self.initial_sync_phase() == super::initial_sync::Phase::Syncing
        {
            tracing::info!("App state sync key arrived, triggering app state sync");
            self.run_initial_app_state_sync().await?;
        }
        Ok(())
    }
    /// Applies a message's effects once. A message not from a received
    /// stanza (history, notifications, our own sends) that comes again is
    /// still upserted, as upstream, but changes nothing else.
    async fn process_published_message(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<&messages::EnvelopeMetadata>,
        credentials: &Credentials,
        history_eligible: bool,
        kind: own::UpsertKind,
        claimed: Option<Option<String>>,
    ) -> Result<(), Error> {
        let processed = &self.inner.processed_messages;
        // A key the inbound publish claimed is this message's already.
        let marked = match claimed {
            Some(marked) => marked,
            None => match processed.begin(
                message,
                metadata.map(|m| &m.key_metadata),
                credentials.me_id()?,
            ) {
                Some(marked) => marked,
                None => return Ok(()),
            },
        };
        let result = self
            .process_message_once(message, metadata, credentials, history_eligible, kind)
            .await;
        if result.is_err()
            && let Some(key) = marked
        {
            processed.forget(&key);
        }
        result
    }
    async fn process_message_once(
        &self,
        message: &proto::WebMessageInfo,
        metadata: Option<&messages::EnvelopeMetadata>,
        credentials: &Credentials,
        history_eligible: bool,
        kind: own::UpsertKind,
    ) -> Result<(), Error> {
        // Upstream 7.3.1: every processed message's secret is kept first, so
        // a vote or bot reply in the same batch finds it.
        self.remember_secret(message).await;
        let mut effects =
            own::effects_received(message, credentials.account_settings.unarchive_chats)?;
        // WhatsApp Web drops the secret of a revoked or unscheduled message.
        self.forget_revoked_secret(message).await;
        // Upstream's fromObject messages (our own sends) have no runtime key
        // properties in what they emit: their key is a protobufjs
        // `MessageKey`, whose JSON drops them, `device` included (#3615).
        let key_metadata = metadata
            .filter(|m| !m.protobuf)
            .map(|m| m.key_metadata.clone());
        if let Some(chat) = effects.chat.as_mut().filter(|c| c.messages.is_some()) {
            chat.message_key_metadata = key_metadata.clone().map(Box::new);
        }
        if let Some(mut update) = effects.mutation.take() {
            match &mut update {
                own::Mutation::Revoke {
                    key_metadata: m, ..
                } => *m = key_metadata.clone(),
                // Upstream #3615: the edited message may come from another
                // device, so the update's key has no `device`.
                own::Mutation::Edit {
                    key_metadata: m, ..
                } => {
                    *m = key_metadata
                        .as_ref()
                        .map(messages::KeyMetadata::without_device)
                }
            }
            self.inner
                .events
                .send(Event::MessageMutations(vec![update]))?;
        }
        if let Some(mut update) = effects.reaction.take() {
            update.key_metadata = key_metadata;
            self.inner
                .events
                .send(Event::MessageReactions(vec![update]))?;
        }
        self.process_phone_protocol(message, history_eligible)
            .await?;
        if !self.inner.decrypt_addons {
            self.process_event_response(message, metadata, credentials)
                .await?;
        } else if messages::addon::takes_branch(message.message.as_ref()) {
            // Upstream 7.3.1: an add-on takes its branch before the stubs.
            self.process_message_addon(message, metadata, credentials, kind)
                .await?;
            if let Some(update) = effects.chat {
                self.inner.events.send_message_chat(update)?;
            }
            return Ok(());
        }
        self.process_group_effects(
            message,
            metadata.as_ref().map(|m| &m.key_metadata),
            credentials,
            &mut effects,
        )?;
        if let Some(update) = effects.chat {
            self.inner.events.send_message_chat(update)?;
        }
        Ok(())
    }
}

/// Our own sent message's metadata (upstream master #3615's
/// `emitOwnMessage`): only `device`, this socket's; `None` before a login.
fn own_message_metadata(
    message: &proto::WebMessageInfo,
    credentials: &Credentials,
) -> Option<messages::EnvelopeMetadata> {
    let me = credentials.me_id().ok()?.to_owned();
    let device = jid::Jid::parse(&me)?.device;
    let chat = message
        .key
        .as_ref()
        .and_then(|k| k.remote_jid.clone())
        .unwrap_or_default();
    Some(messages::EnvelopeMetadata {
        key_metadata: messages::KeyMetadata {
            device,
            ..Default::default()
        },
        category: None,
        retry_count: None,
        author: me,
        sender: chat,
        protobuf: true,
        plain_context_info: false,
        status: Default::default(),
    })
}
