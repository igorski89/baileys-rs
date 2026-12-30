//! Received add-ons that use a parent's message secret, decrypted and
//! emitted as upstream 7.3.1's `processMessageAddon` does
//! (`Config::decrypt_addons`).
//!
//! The decryption ([`addon::decrypt`]) is synchronous and runs on a blocking
//! thread, since its store and LID/PN lookups block. Its lookups of the app's
//! parent go back to this task: the blocking thread sends the key and waits
//! for the answer, while this task awaits `get_message` itself. So the app is
//! asked lazily and in upstream's order (never when the store has the
//! parent), its future runs on the caller's runtime as every other
//! `get_message` call does, and no runtime thread ever blocks on it, which a
//! `Handle::block_on` on a current-thread runtime could not promise. A side
//! that goes away reads as a miss on the other.
//!
//! Meta AI replies (`<enc type="msmsg">`) take the same bridge, through
//! [`Socket::handle_bot_message`] (7.3.1's `handleBotMessage`).
use super::{Error, Event, Socket, load_credentials};
use crate::{
    auth::Credentials,
    binary::{BinaryNode, NodeContent},
    messages::{
        self, EnvelopeMetadata,
        addon::{self, Emission},
        incoming::{self, Plan},
        own, secrets,
    },
    proto,
};
use std::{future::Future, pin::Pin};
use tokio::sync::{mpsc, oneshot};

type AppRequest = (proto::MessageKey, oneshot::Sender<Option<proto::Message>>);

/// The socket's lookups, on the blocking thread.
struct Lookups {
    store: secrets::Store,
    mapping: crate::signal::mapping::Store,
    me: Option<String>,
    now_s: u64,
    app: mpsc::Sender<AppRequest>,
}
impl addon::Lookups for Lookups {
    fn stored_parent(&self, key: &proto::MessageKey) -> Option<addon::Parent> {
        self.store
            .get(key, self.me.as_deref(), self.now_s)
            .map(addon::Parent::from)
    }
    fn app_parent(&self, key: &proto::MessageKey) -> Option<addon::Parent> {
        let (reply, answer) = oneshot::channel();
        self.app.blocking_send((key.clone(), reply)).ok()?;
        answer
            .blocking_recv()
            .ok()
            .flatten()
            .map(|message| addon::Parent::from_message(&message))
    }
    fn alternate(&self, plain: &str) -> Option<String> {
        super::message_secrets::stored_alternate(&self.mapping, plain)
    }
}

impl addon::Emission {
    /// The socket event of an emission (`None` for the two that emit
    /// nothing). A comment is upserted as `kind`, with the envelope's receive
    /// properties and no durable-inbox receipt: the envelope's upsert has it.
    pub fn into_event(
        self,
        kind: own::UpsertKind,
        metadata: Option<&EnvelopeMetadata>,
    ) -> Option<Event> {
        Some(match self {
            Emission::Update(update) => Event::MessageUpdates(vec![*update]),
            Emission::Reaction(reaction) => Event::MessageReactions(vec![*reaction]),
            Emission::Comment(comment) => Event::MessagesUpserted(own::Upsert {
                messages: vec![*comment],
                kind,
                request_id: None,
                metadata: metadata
                    .cloned()
                    .map(|mut m| {
                        // The decrypted comment is a protobufjs message.
                        m.plain_context_info = false;
                        m
                    })
                    .into_iter()
                    .collect(),
                metadata_indices: vec![],
                runtime_fields: vec![],
                receipt: Default::default(),
            }),
            Emission::EditWithoutMessage | Emission::Unmapped => return None,
        })
    }
}

/// What the blocking thread needs, owned.
struct Work {
    message: proto::WebMessageInfo,
    participant_alt: Option<String>,
    remote_jid_alt: Option<String>,
    me: String,
    lid: Option<String>,
}
#[inline(never)]
fn work(
    message: &proto::WebMessageInfo,
    metadata: Option<&EnvelopeMetadata>,
    credentials: &Credentials,
) -> Result<Box<Work>, Error> {
    let key_metadata = metadata.map(|m| &m.key_metadata);
    Ok(Box::new(Work {
        message: message.clone(),
        participant_alt: key_metadata.and_then(|m| m.participant_alt.clone()),
        remote_jid_alt: key_metadata.and_then(|m| m.remote_jid_alt.clone()),
        me: credentials.me_id()?.to_owned(),
        lid: credentials
            .me
            .as_ref()
            .and_then(|m| m.lid.clone())
            .filter(|l| !l.is_empty()),
    }))
}

impl Socket {
    /// Upstream's `processMessageAddon`, for a message that takes the add-on
    /// branch. Failures are logged (at debug when the parent or its secret is
    /// missing, else at warn) and emit nothing.
    pub(super) fn process_message_addon<'a>(
        &'a self,
        message: &'a proto::WebMessageInfo,
        metadata: Option<&'a EnvelopeMetadata>,
        credentials: &'a Credentials,
        kind: own::UpsertKind,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let work = work(message, metadata, credentials)?;
            let result = self.decrypt_addon(work).await;
            let key = message.key.as_ref();
            let decrypted = match result {
                Ok(decrypted) => decrypted,
                Err(failure) => {
                    if failure.reason.is_expected() {
                        tracing::debug!(?key, kind = ?failure.kind.map(addon::Kind::as_str), reason = failure.reason.as_str(), target_key = ?failure.target_key, "could not decrypt message addon");
                    } else {
                        tracing::warn!(?key, kind = ?failure.kind.map(addon::Kind::as_str), reason = failure.reason.as_str(), target_key = ?failure.target_key, "could not decrypt message addon");
                    }
                    return Ok(());
                }
            };
            let addon_kind = decrypted.kind;
            // The keys it emits take the runtime properties only from a received
            // (plain) message; our own sends' keys are protobufjs messages.
            let emitted = metadata.filter(|m| !m.protobuf).map(|m| &m.key_metadata);
            let emission = addon::emission(message, emitted, decrypted);
            match &emission {
                Emission::EditWithoutMessage => {
                    tracing::warn!(
                        ?key,
                        kind = addon_kind.as_str(),
                        "decrypted edit carries no edited message"
                    );
                }
                Emission::Unmapped => {
                    tracing::debug!(
                        ?key,
                        kind = addon_kind.as_str(),
                        "decrypted message addon has no event mapping"
                    );
                }
                // A comment's own secret is inside the encrypted payload, so
                // the envelope did not carry it.
                Emission::Comment(comment) => self.remember_secret(comment).await,
                Emission::Update(_) | Emission::Reaction(_) => {}
            }
            if let Some(event) = emission.into_event(kind, metadata) {
                self.inner.events.send(event)?;
            }
            Ok(())
        })
    }

    /// Run the decryption on a blocking thread, answering its app lookups
    /// here (see the module docs).
    async fn decrypt_addon(&self, work: Box<Work>) -> Result<addon::Decrypted, addon::Failure> {
        let me = work.me.clone();
        self.decrypt_with_lookups(me, move |lookups| {
            let key = work.message.key.clone().unwrap_or_default();
            let input = addon::Input {
                key: &key,
                participant_alt: work.participant_alt.as_deref(),
                remote_jid_alt: work.remote_jid_alt.as_deref(),
                message: work.message.message.as_ref(),
                message_timestamp: work.message.message_timestamp,
            };
            let me = addon::Me {
                id: &work.me,
                lid: work.lid.as_deref(),
            };
            addon::decrypt(&input, me, lookups)
        })
        .await
    }

    /// Run `decrypt` on a blocking thread with the socket's lookups,
    /// answering its app lookups on this task.
    async fn decrypt_with_lookups<F>(
        &self,
        me: String,
        decrypt: F,
    ) -> Result<addon::Decrypted, addon::Failure>
    where
        F: FnOnce(&Lookups) -> Result<addon::Decrypted, addon::Failure> + Send + 'static,
    {
        let (app, mut requests) = mpsc::channel::<AppRequest>(1);
        let lookups = Lookups {
            store: secrets::Store::new(self.inner.store.clone()),
            mapping: self.inner.decryptor.direct.lid_mapping().clone(),
            me: Some(me),
            now_s: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            app,
        };
        let mut task = tokio::task::spawn_blocking(move || decrypt(&lookups));
        let failed = || addon::Failure {
            reason: addon::Reason::NotAddon,
            kind: None,
            target_key: None,
        };
        loop {
            tokio::select! {
                result = &mut task => return result.map_err(|_| {
                    tracing::warn!("message addon: the decryption task failed");
                    failed()
                })?,
                Some((key, reply)) = requests.recv() => {
                    let found = match self.inner.get_message.get(key.clone()).await {
                        Ok(found) => found,
                        Err(error) => {
                            // Upstream's makeAddonParentLookup: a failing lookup is a miss.
                            tracing::warn!(?error, ?key, "addon: parent lookup failed");
                            None
                        }
                    };
                    let _ = reply.send(found);
                }
            }
        }
    }

    /// Upstream 7.3.1's `handleBotMessage` (`Config::decrypt_addons`): a Meta
    /// AI reply is sealed with a key derived from the `messageSecret` of the
    /// message we sent the bot. Decrypted, it gets a delivery receipt and is
    /// upserted (`append` when offline); without that parent, or on any
    /// failure before the receipt, it is NACKed 495 as WA Web does. There is
    /// no retry receipt for msmsg. The caller holds the message lock.
    pub(super) async fn handle_bot_message(
        &self,
        node: &BinaryNode,
        acked: &mut bool,
    ) -> Result<(), Error> {
        let result = self.bot_message_work(node, acked).await;
        if let Err(error) = &result {
            tracing::error!(?error, msg_id = ?node.attrs.get("id"), "error in handling msmsg");
            if !*acked && self.connection_open() {
                *acked = true;
                if let Err(error) = self.nack_bot_message(node, "unhandled-error").await {
                    tracing::error!(?error, "failed to ack msmsg after error");
                }
            }
        }
        // Upstream's handler settles once it has answered the stanza.
        Ok(())
    }
    async fn nack_bot_message(&self, node: &BinaryNode, reason: &str) -> Result<(), Error> {
        tracing::debug!(msg_id = ?node.attrs.get("id"), from = ?node.attrs.get("from"), reason, "could not decrypt msmsg");
        self.send_message_ack(node, Some(495)).await
    }
    async fn bot_message_work(&self, node: &BinaryNode, acked: &mut bool) -> Result<(), Error> {
        let attr =
            |child: Option<&BinaryNode>, name: &str| child.and_then(|n| n.attrs.get(name)).cloned();
        let meta = node.child("meta");
        let bot = node.child("bot");
        let ciphertext = match node.child("enc").and_then(|n| n.content.as_ref()) {
            Some(NodeContent::Bytes(bytes)) => Some(bytes.clone()),
            _ => None,
        };
        let target_id = attr(meta, "target_id").filter(|s| !s.is_empty());
        let (Some(ciphertext), Some(target_id)) = (ciphertext, target_id) else {
            *acked = true;
            return self.nack_bot_message(node, "invalid-envelope").await;
        };
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let me = credentials.me_id()?.to_owned();
        let lid = credentials
            .me
            .as_ref()
            .and_then(|m| m.lid.clone())
            .unwrap_or_default();
        let mut envelope = match messages::decode_bot_node(node, &me, &lid) {
            Ok(envelope) => envelope,
            Err(error) => {
                tracing::debug!(?error, "undecodable msmsg stanza");
                *acked = true;
                return self.nack_bot_message(node, "undecodable-stanza").await;
            }
        };
        let key = envelope.message.key.clone().unwrap_or_default();
        let author = envelope.author.clone();
        let target_sender = attr(meta, "target_sender_jid");
        let target_chat = attr(meta, "target_chat_jid");
        // Upstream master 721f439e: the chat by LID too.
        let target_chat_lid = attr(meta, "target_chat_jid_lid");
        let edit_target = attr(bot, "edit_target_id");
        let edit_type = attr(bot, "edit");
        let (bot_key, bot_me, bot_lid) = (key.clone(), me.clone(), lid.clone());
        let result = self
            .decrypt_with_lookups(me.clone(), move |lookups| {
                let input = addon::BotInput {
                    ciphertext: &ciphertext,
                    author: &author,
                    target_id: &target_id,
                    target_sender_jid: target_sender.as_deref(),
                    target_chat_jid: target_chat.as_deref(),
                    target_chat_lid: target_chat_lid.as_deref(),
                    edit_target_id: edit_target.as_deref(),
                    edit_type: edit_type.as_deref(),
                };
                let me = addon::Me {
                    id: &bot_me,
                    lid: Some(bot_lid.as_str()).filter(|l| !l.is_empty()),
                };
                addon::decrypt_bot(&bot_key, &input, me, lookups)
            })
            .await;
        let decrypted = match result {
            Ok(decrypted) => decrypted,
            Err(failure) => {
                tracing::debug!(reason = failure.reason.as_str(), target_key = ?failure.target_key, "msmsg: no decryption");
                *acked = true;
                return self.nack_bot_message(node, failure.reason.as_str()).await;
            }
        };
        let (addon::Kind::BotMessage, addon::Content::Message(message)) =
            (decrypted.kind, decrypted.content)
        else {
            *acked = true;
            return self.nack_bot_message(node, "not-bot-message").await;
        };
        envelope.message.message = Some(*message);
        if self.inner.emit_raw_messages {
            let _ = self
                .inner
                .events
                .send(Event::RawMessage(messages::RawMessage {
                    key: key.clone(),
                    bytes: decrypted.plaintext.to_vec().into(),
                }));
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Config)?
            .as_secs();
        let active = self
            .inner
            .active_receipts
            .load(std::sync::atomic::Ordering::Relaxed);
        let Plan::Delivery {
            kind, participant, ..
        } = incoming::plan_with(&envelope, node, active, now, true)
        else {
            *acked = true;
            return self.nack_bot_message(node, "not-bot-message").await;
        };
        let remote = key.remote_jid.clone().unwrap_or_default();
        let id = key.id.clone().unwrap_or_default();
        *acked = true;
        // As for any decrypted message (upstream's answerDecrypted): a
        // failed receipt falls back to a plain ack.
        if let Err(error) = self
            .send_receipt(
                &remote,
                participant.as_deref(),
                std::slice::from_ref(&id),
                kind,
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
        incoming::clean_with_addons(&mut envelope.message, &me, &lid)?;
        // Upstream master #3116: a redelivered copy reaches no caller.
        self.publish_inbound_as(
            &envelope.message,
            Some(EnvelopeMetadata::from(&envelope)),
            if node.attrs.get("offline").is_some_and(|s| !s.is_empty()) {
                own::UpsertKind::Append
            } else {
                own::UpsertKind::Notify
            },
            own::Receipt::default(),
        )
        .await
        .map(|_| ())
    }
}
