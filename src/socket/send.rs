use super::{Error, Inner, RelayOptions, Socket, load_credentials};
use crate::{
    binary::BinaryNode,
    jid,
    messages::{self, generation, own},
    proto, relay, scheduled,
};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct SendOptions {
    pub message_id: Option<String>,
    pub timestamp_seconds: Option<u64>,
    pub quoted: Option<proto::WebMessageInfo>,
    /// The quoted key's `remoteJidAlt`: the other ID (LID or number) of its chat.
    pub quoted_remote_jid_alt: Option<String>,
    pub ephemeral_expiration: Option<u32>,
    pub content: generation::ContentOptions,
    pub hooks: Option<generation::GenerationHooks>,
    pub media_hooks: Option<crate::media::PreparationHooks>,
    pub use_cached_group_metadata: bool,
    pub cached_group_metadata: Option<crate::groups::Metadata>,
    pub status_jid_list: Vec<String>,
    /// Schedule the message for this time, in unix seconds (upstream 7.2.4's
    /// `scheduledTimestamp`): only text or one image or video, not view once,
    /// in individual chats and groups. It is sent now, encrypted, and shown at
    /// that time; [`Socket::unschedule_message`] cancels it.
    pub scheduled_timestamp: Option<u64>,
    /// Mark a channel post, or an edit or delete of one, as for subscribers
    /// only (upstream 7.3.1's `newsletterSubscriberOnly`).
    pub newsletter_subscriber_only: bool,
    /// The target post's server ID, for a channel reaction or delete: what
    /// upstream reads from the key's `server_id`, which `MessageKey` cannot
    /// carry here. Without it the server ID from the post's publish ACK is
    /// used, if this socket saw it.
    pub target_server_id: Option<String>,
    /// Send to a group as a group status (upstream 7.3.1's `groupStatus`,
    /// #3032): a post is wrapped in `groupStatusMessageV2`; reactions and
    /// deletes of a group status go unwrapped. Every stanza is marked
    /// `<meta is_group_status="true">`. Only to a group.
    pub group_status: bool,
    /// Users or groups a status to `status@broadcast` mentions (upstream
    /// 7.3.1's `statusMentions`, at most 5): the status carries
    /// `<meta><mentioned_users>` and each gets a mention notice after it.
    /// The status still goes only to `status_jid_list`.
    pub status_mentions: Vec<String>,
}
impl Default for SendOptions {
    fn default() -> Self {
        Self {
            message_id: None,
            timestamp_seconds: None,
            quoted: None,
            quoted_remote_jid_alt: None,
            ephemeral_expiration: None,
            content: Default::default(),
            hooks: None,
            media_hooks: None,
            use_cached_group_metadata: true,
            cached_group_metadata: None,
            status_jid_list: vec![],
            scheduled_timestamp: None,
            newsletter_subscriber_only: false,
            target_server_id: None,
            group_status: false,
            status_mentions: vec![],
        }
    }
}
impl SendOptions {
    /// Read upstream's `MiscMessageGenerationOptions` object as JSON: `quoted`
    /// (a full message), `ephemeralExpiration`, `messageId`, `timestamp`
    /// (milliseconds), `statusJidList`, `backgroundColor`, `font`,
    /// `useCachedGroupMetadata`, `newsletterSubscriberOnly`, `groupStatus` and
    /// `statusMentions`. Other fields
    /// are ignored, as upstream ignores options it does not use.
    pub fn from_json(value: &serde_json::Value) -> Result<Self, generation::Error> {
        use crate::proto_json::JsonField;
        use serde_json::Value;
        let invalid = |field: &str| generation::Error::Json(format!("invalid option {field}"));
        let options = value.as_object().ok_or_else(|| invalid("object"))?;
        let get = |name: &str| options.get(name).filter(|v| !v.is_null());
        let mut result = Self::default();
        if let Some(quoted) = get("quoted") {
            result.quoted = Some(
                proto::WebMessageInfo::from_value(quoted)
                    .map_err(|e| generation::Error::Json(format!("quoted: {e}")))?,
            );
            result.quoted_remote_jid_alt =
                quoted["key"]["remoteJidAlt"].as_str().map(str::to_owned);
        }
        if let Some(expiration) = get("ephemeralExpiration") {
            let seconds = match expiration {
                Value::String(s) => s.trim().parse::<f64>().ok(),
                other => other.as_f64(),
            }
            .ok_or_else(|| invalid("ephemeralExpiration"))?;
            result.ephemeral_expiration = Some(seconds as u32);
        }
        if let Some(id) = get("messageId") {
            result.message_id = Some(id.as_str().ok_or_else(|| invalid("messageId"))?.into());
        }
        if let Some(timestamp) = get("timestamp") {
            let ms = timestamp.as_f64().ok_or_else(|| invalid("timestamp"))?;
            result.timestamp_seconds = Some((ms / 1000.0).floor() as u64);
        }
        if let Some(list) = get("statusJidList") {
            result.status_jid_list = list
                .as_array()
                .ok_or_else(|| invalid("statusJidList"))?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| invalid("statusJidList"))
                })
                .collect::<Result<_, _>>()?;
        }
        if let Some(color) = get("backgroundColor") {
            result.content.background_color = Some(match color {
                Value::String(s) => generation::Color::Hex(s.clone()),
                other => generation::Color::Number(
                    other.as_f64().ok_or_else(|| invalid("backgroundColor"))?,
                ),
            });
        }
        if let Some(font) = get("font") {
            result.content.font = Some(font.as_f64().ok_or_else(|| invalid("font"))? as i32);
        }
        if let Some(cached) = options.get("useCachedGroupMetadata") {
            result.use_cached_group_metadata = cached.as_bool().unwrap_or(false);
        }
        result.group_status = options.get("groupStatus").is_some_and(|v| match v {
            Value::Bool(b) => *b,
            Value::Null => false,
            Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
            Value::String(s) => !s.is_empty(),
            _ => true,
        });
        if let Some(list) = get("statusMentions") {
            result.status_mentions = list
                .as_array()
                .ok_or_else(|| invalid("statusMentions"))?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| invalid("statusMentions"))
                })
                .collect::<Result<_, _>>()?;
        }
        // Upstream checks `newsletterSubscriberOnly === true`.
        result.newsletter_subscriber_only =
            options.get("newsletterSubscriberOnly") == Some(&Value::Bool(true));
        Ok(result)
    }
}
/// Source send-message metadata precedence: delete, edit, pin, poll, event.
pub fn send_metadata(
    content: &generation::Content,
    modifiers: &generation::Modifiers,
) -> relay::StanzaOptions {
    use generation::Content;
    let mut options = relay::StanzaOptions::default();
    if let Content::Delete(key) = content {
        options.additional_attributes.insert(
            "edit".into(),
            if key
                .remote_jid
                .as_deref()
                .is_some_and(|j| j.ends_with("@g.us"))
                && key.from_me != Some(true)
            {
                "8"
            } else {
                "7"
            }
            .into(),
        );
    } else if modifiers.edit.is_some() {
        options
            .additional_attributes
            .insert("edit".into(), "1".into());
    } else if matches!(content, Content::Pin { .. }) {
        options
            .additional_attributes
            .insert("edit".into(), "2".into());
    } else if let Content::Keep { key, undo: true } = content
        && key.key.from_me == Some(true)
    {
        // WAWebSendMsgCommonApi.getEditAttrValue: undoing a keep on your own
        // message counts as a sender revoke (upstream 7.3.1, 34ec72ed).
        options
            .additional_attributes
            .insert("edit".into(), "7".into());
    } else if matches!(content, Content::Poll(_)) {
        options
            .additional_nodes
            .push(BinaryNode::new("meta").attr("polltype", "creation"));
    } else if matches!(content, Content::Event(_)) {
        options
            .additional_nodes
            .push(BinaryNode::new("meta").attr("event_type", "creation"));
    }
    options
}
impl Socket {
    /// Generate and relay a message; group disappearing settings return None after their IQ.
    pub async fn send_message(
        &self,
        destination: &str,
        content: &generation::Content,
        modifiers: &generation::Modifiers,
        options: SendOptions,
    ) -> Result<Option<proto::WebMessageInfo>, Error> {
        let credentials = load_credentials(self.inner.store.clone()).await?;
        let user_jid = credentials.me_id()?.to_owned();
        if let generation::Content::Disappearing(value) = content
            && destination.ends_with("@g.us")
        {
            if options.scheduled_timestamp.is_some() {
                return Err(invalid_schedule(
                    "A group setting change cannot be scheduled",
                ));
            }
            self.group_toggle_ephemeral(destination, u64::from(value.expiration()))
                .await?;
            return Ok(None);
        }
        // Upstream 7.3.1 (#3032): checked before anything else is.
        let mentions = super::addon_send::check_status_options(
            destination,
            options.group_status,
            &options.status_mentions,
        )?;
        // Upstream 7.3.1 (7.1.1 row 12): the association is checked before
        // anything is generated or uploaded.
        let association = match &modifiers.association {
            Some(association) => Some((
                messages::association::check(
                    association,
                    modifiers.album_parent_key.is_some(),
                    sent_kind(destination, content, modifiers),
                )?,
                &association.parent,
            )),
            None => None,
        };
        if let Some(timestamp) = options.scheduled_timestamp {
            check_schedule(
                destination,
                content,
                modifiers,
                timestamp,
                options.group_status || !mentions.is_empty(),
            )?;
        }
        // Upstream 7.3.1 (64e06c65): a status reaction's key names status@broadcast when it names no
        // chat, and its poster without a device.
        let status_reaction;
        let content = match content {
            generation::Content::Reaction(reaction)
                if destination == crate::jid::STORIES_JID && reaction.key.is_some() =>
            {
                let mut reaction = reaction.clone();
                let key = reaction.key.as_mut().unwrap();
                if key.remote_jid.as_deref().is_none_or(str::is_empty) {
                    key.remote_jid = Some(destination.to_owned());
                }
                if let Some(participant) = key.participant.as_mut().filter(|p| !p.is_empty()) {
                    *participant = crate::jid::normalized_user(participant);
                }
                status_reaction = generation::Content::Reaction(reaction);
                &status_reaction
            }
            _ => content,
        };
        let channel = crate::jid::Jid::parse(destination).is_some_and(|j| j.is_newsletter());
        let channel_plan = if channel {
            Some(self.channel_plan(destination, content, modifiers, &options)?)
        } else {
            None
        };
        let id = match options.message_id.clone() {
            Some(id) => id,
            None => messages::generate_id_v2(Some(&user_jid))?,
        };
        let hooks = options
            .hooks
            .as_ref()
            .unwrap_or(&self.inner.generation_hooks);
        let media_hooks = options
            .media_hooks
            .as_ref()
            .unwrap_or(&self.inner.media_preparation_hooks);
        let mut content_options = options.content.clone();
        // Channel media is uploaded to the channel paths (upstream 7.1.1).
        content_options.media.upload.newsletter |= channel;
        // Upstream 7.3.1 (#3105): stickers with sound are forwarded wrapped.
        content_options.sound_sticker_forwards = true;
        // Sound stickers and sticker packs check where they go (upstream 7.3.1).
        content_options.media.destination = Some(destination.into());
        let socket_hooks = SocketContentHooks {
            socket: self,
            base: hooks.get(),
            media: media_hooks.get(),
            destination,
            channel_upload: channel.then(Default::default),
        };
        let generation_options = generation::Options {
            user_jid,
            message_id: Some(id),
            timestamp_seconds: options.timestamp_seconds,
            quoted: options.quoted.clone(),
            quoted_remote_jid_alt: options.quoted_remote_jid_alt.clone(),
            ephemeral_expiration: options.ephemeral_expiration,
            channel_quotes: true,
            group_status: options.group_status,
            sound_sticker_quotes: true,
        };
        // Upstream 7.3.1: an associated message waits for the ACK of a parent
        // this socket sent, before its own upload (an album's images never did).
        if let Some((kind, parent)) = association
            && messages::association::waits_for_parent(kind, parent)
        {
            self.wait_for_parent_ack(destination, parent).await?;
        }
        // Upstream 7.3.1 (34ec72ed): keeps only go to the chat of the message.
        if let generation::Content::Keep { key, undo } = content {
            self.assert_addon_chat(if *undo { "unkeep" } else { "keep" }, destination, key)
                .await?;
        }
        // Votes, event answers and poll options need the parent's secret,
        // which only the socket finds; they skip content generation.
        let addon = Box::pin(self.build_addon_content(destination, content, hooks.get())).await?;
        // Keep protobuf-heavy generation and relay futures out of the caller's stack frame.
        let full = match addon {
            Some(message) => generation::from_content(destination, message, &generation_options)?,
            None => {
                Box::pin(generation::generate(
                    destination,
                    content,
                    modifiers,
                    &content_options,
                    &generation_options,
                    &socket_hooks,
                ))
                .await?
            }
        };
        let mut full = full;
        if let (Some((kind, parent)), Some(message)) = (association, full.message.as_mut()) {
            let mutation = channel_plan.as_ref().is_some_and(|plan| plan.is_mutation());
            messages::association::associate(message, kind, parent, mutation, destination);
        }
        if let Some(plan) = channel_plan {
            let upload = socket_hooks
                .channel_upload
                .as_ref()
                .and_then(|slot| slot.lock().ok()?.take());
            let full = Box::pin(self.send_channel_message(
                destination,
                full,
                plan,
                &options,
                upload,
                send_metadata(content, modifiers).additional_attributes,
            ))
            .await?;
            if let Some(sender) = &self.inner.own_messages {
                let _ = sender.send(full.clone());
            }
            return Ok(Some(full));
        }
        let mut stanza = send_metadata(content, modifiers);
        if !mentions.is_empty() {
            stanza
                .additional_nodes
                .push(super::addon_send::mentioned_users_meta(&mentions));
        }
        let mut enc_media_type = None;
        let scheduled = match options.scheduled_timestamp {
            Some(timestamp) => {
                let original = full
                    .message
                    .clone()
                    .ok_or(generation::Error::InvalidContent)?;
                if let Some(reason) = scheduled::unschedulable_reason(Some(&original)) {
                    return Err(invalid_schedule(&format!(
                        "This message cannot be scheduled: {reason}"
                    )));
                }
                // WAWebScheduledMsgSenderJob.maybeWrapScheduledMessageForSend: the
                // stanza keeps the type and mediatype of the message inside, and
                // the key goes in <meta type="scheduled_message">.
                let sent = scheduled::encrypt(&original, scheduled::Randomness::generate())
                    .map_err(crate::relay::Error::from)?;
                stanza.additional_attributes.insert(
                    "type".into(),
                    crate::relay::message_type(Some(&original)).into(),
                );
                enc_media_type = Some(crate::relay::enc_media_type(&original).to_owned());
                stanza.additional_nodes.push(scheduled::meta_node(
                    &sent.reveal_key_id,
                    Some((timestamp, &sent.reveal_key)),
                ));
                full.message = Some(sent.wrapped.clone());
                let key = full.key.clone().unwrap_or_default();
                Box::pin(self.remember_scheduled(&key, &sent, timestamp)).await;
                Some(Box::new((key, sent, timestamp)))
            }
            None => None,
        };
        let relayed = Box::pin(
            self.relay_message(
                destination,
                full.message
                    .clone()
                    .ok_or(generation::Error::InvalidContent)?,
                RelayOptions {
                    message_id: full.key.as_ref().and_then(|k| k.id.clone()),
                    stanza,
                    use_cached_group_metadata: options.use_cached_group_metadata,
                    cached_group_metadata: options.cached_group_metadata,
                    status_jid_list: options.status_jid_list,
                    group_status: options.group_status,
                    enc_media_type,
                    // A scheduled message is accepted only once the server acks it.
                    await_server_ack: scheduled.is_some(),
                    ..Default::default()
                },
            ),
        )
        .await;
        if let Err(error) = relayed {
            if let Some(scheduled) = &scheduled {
                let (key, sent, _) = scheduled.as_ref();
                // Kept when the outcome is unknown (timeout, lost connection), so
                // a later post still matches.
                // Upstream finishes waiting acks with 428 on close; here they
                // carry the close's own code, so the kind of error decides.
                let unknown = matches!(
                    error,
                    Error::Closed(_) | Error::QueryTimeout { .. } | Error::Timeout
                );
                if !unknown {
                    Box::pin(self.forget_scheduled(key, &sent.reveal_key_id)).await;
                }
                if unknown {
                    // The record is kept so a later post still matches; the
                    // caller gets the key too, in case this socket ends first.
                    self.announce_scheduled(key, sent, scheduled.2);
                }
                if error.status_code() == Some(scheduled::LIMIT_NACK_CODE) {
                    return Err(scheduled::SendError::Limit.into());
                }
            }
            return Err(error);
        }
        if let Some(scheduled) = &scheduled {
            let (key, sent, timestamp) = scheduled.as_ref();
            self.announce_scheduled(key, sent, *timestamp);
        }
        if let Some(sender) = &self.inner.own_messages {
            let _ = sender.send(full.clone());
        }
        if !mentions.is_empty() {
            let key = full.key.clone().unwrap_or_default();
            Box::pin(self.send_status_mention_notices(&key, &mentions)).await;
        }
        Ok(Some(full))
    }
}
impl Socket {
    /// Upstream master #3615 (`emitOwnMessage`, `messages-send.ts:3351`): our
    /// own sent message's key names this socket's device. The message stays
    /// a protobufjs `WebMessageInfo` (`protobuf`), so only the key gains it.
    async fn own_message_metadata(
        &self,
        message: &proto::WebMessageInfo,
    ) -> Option<messages::EnvelopeMetadata> {
        let me = load_credentials(self.inner.store.clone())
            .await
            .ok()?
            .me_id()
            .ok()?
            .to_owned();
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
}
pub(super) fn spawn_own_worker(
    inner: &Arc<Inner>,
    mut receiver: super::queue::Receiver<proto::WebMessageInfo>,
) {
    let weak = Arc::downgrade(inner);
    super::supervisor::spawn(
        super::supervisor::commands(inner),
        "own message",
        async move {
            while let Some(message) = receiver.recv().await {
                let Some(inner) = weak.upgrade() else { break };
                let socket = Socket { inner };
                let metadata = socket.own_message_metadata(&message).await;
                let result = socket
                    .publish_message(&message, metadata, own::UpsertKind::Append)
                    .await;
                if let Err(error) = result {
                    tracing::debug!(?error, "own message processing failed");
                }
            }
        },
    );
}

struct SocketContentHooks<'a> {
    socket: &'a Socket,
    base: &'a dyn generation::ContentHooks,
    media: &'a dyn crate::media::PrepareHooks,
    destination: &'a str,
    /// For a channel: the handle of the media
    /// uploaded for this send, which its publish stanza names.
    channel_upload: Option<std::sync::Mutex<Option<crate::channels::Upload>>>,
}
/// Passes a channel upload on and keeps the server's answer (its handle).
struct RecordingUploader {
    inner: Option<crate::media::UploadFunction>,
    socket: Socket,
    response: Arc<std::sync::Mutex<Option<crate::media::UploadResponse>>>,
}
impl crate::media::MediaUploader for RecordingUploader {
    fn upload_media<'a>(
        &'a self,
        path: std::path::PathBuf,
        kind: crate::media::MediaType,
        hash: String,
        options: crate::media::UploadOptions,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::media::UploadResponse, crate::media::Error>,
    > {
        Box::pin(async move {
            let uploader: &dyn crate::media::MediaUploader = match &self.inner {
                Some(inner) => inner.get(),
                None => &self.socket,
            };
            let response = uploader.upload_media(path, kind, hash, options).await?;
            if let Ok(mut slot) = self.response.lock() {
                *slot = Some(response.clone());
            }
            Ok(response)
        })
    }
}
impl generation::ContentHooks for SocketContentHooks<'_> {
    fn link_preview(
        &self,
        url: String,
    ) -> generation::HookFuture<'_, Option<generation::LinkPreview>> {
        Box::pin(async move {
            // A configured hook takes precedence over the built-in generator.
            let provided = self.base.link_preview(url.clone()).await?;
            let config = &self.socket.inner.link_previews;
            if provided.is_some() || !config.enabled {
                return Ok(provided);
            }
            let info = crate::link_preview::url_info(
                &url,
                config.image_thumbnail_width,
                config.high_quality,
                self,
            )
            .await
            .map_err(|error| generation::Error::Hook(error.to_string()))?;
            Ok(info.map(|info| generation::LinkPreview {
                matched_text: Some(info.matched_text),
                jpeg_thumbnail: info.jpeg_thumbnail,
                description: info.description,
                title: Some(info.title),
                high_quality_thumbnail: info.high_quality_thumbnail,
            }))
        })
    }
    fn invite_thumbnail(&self, jid: String) -> generation::HookFuture<'_, Option<Vec<u8>>> {
        self.base.invite_thumbnail(jid)
    }
    fn call_link(
        &self,
        kind: generation::CallKind,
        time: i64,
    ) -> generation::HookFuture<'_, Option<String>> {
        self.base.call_link(kind, time)
    }
    fn now_ms(&self) -> Result<i64, generation::Error> {
        self.base.now_ms()
    }
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        self.base.message_secret()
    }
    fn read_sticker_sound<'a>(
        &'a self,
        input: &'a crate::media::Input,
        options: &'a crate::media::PrepareOptions,
    ) -> generation::HookFuture<'a, crate::media::StickerSound> {
        Box::pin(async move {
            let http = self.socket.media_http().await?;
            Ok(crate::media::read_sticker_sound(input, http, options).await?)
        })
    }
    fn prepare_sticker_pack<'a>(
        &'a self,
        pack: &'a crate::media::StickerPack,
        options: &'a crate::media::PrepareOptions,
    ) -> generation::HookFuture<'a, crate::proto::message::StickerPackMessage> {
        Box::pin(async move {
            let mut options = options.clone();
            options.destination = Some(self.destination.into());
            let http = self.socket.media_http().await?;
            let uploader: &dyn crate::media::MediaUploader = options
                .uploader
                .as_ref()
                .map(|u| u.get())
                .unwrap_or(self.socket);
            Ok(
                crate::media::prepare_sticker_pack(pack, &options, http, uploader, self.media)
                    .await?,
            )
        })
    }
    fn prepare_media<'a>(
        &'a self,
        request: &'a crate::media::Request,
        options: &'a crate::media::PrepareOptions,
    ) -> generation::HookFuture<'a, crate::proto::Message> {
        Box::pin(async move {
            let mut options = options.clone();
            options.destination = Some(self.destination.into());
            let response = Arc::new(std::sync::Mutex::new(None));
            if self.channel_upload.is_some() {
                // Upstream 7.1.1: the answer's handle is kept for the stanza
                // (`send_message` already set `upload.newsletter`).
                options.uploader = Some(crate::media::UploadFunction::new(RecordingUploader {
                    inner: options.uploader.take(),
                    socket: self.socket.clone(),
                    response: response.clone(),
                }));
            }
            let message = self
                .socket
                .prepare_media_message(request, &options, self.media)
                .await
                .map_err(|e| {
                    generation::Error::Media(crate::media::Error::Refresh {
                        status: e.status_code(),
                        message: e.to_string(),
                    })
                })?;
            if let Some(slot) = &self.channel_upload {
                let handle = response
                    .lock()
                    .ok()
                    .and_then(|r| r.as_ref()?.handle.clone())
                    .filter(|h| !h.is_empty());
                let upload = handle.map(|handle| {
                    let (url, direct_path) =
                        crate::channels::upload_paths(&message).unwrap_or_default();
                    crate::channels::Upload {
                        handle,
                        url: url.map(str::to_owned),
                        direct_path: direct_path.map(str::to_owned),
                    }
                });
                if let Ok(mut slot) = slot.lock() {
                    *slot = upload;
                }
            }
            Ok(message)
        })
    }
}

impl crate::link_preview::Source for SocketContentHooks<'_> {
    fn page<'a>(
        &'a self,
        url: &'a str,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::link_preview::Page, crate::link_preview::Error>,
    > {
        use crate::link_preview::{Error, Page};
        Box::pin(async move {
            let http = self.socket.link_preview_http().await?;
            let limit = self.socket.inner.link_previews.timeout;
            // As upstream's AbortSignal, the time limit also covers the body.
            tokio::time::timeout(limit, async {
                let response = http.fetch_preview(url, limit).await?;
                let url = response.url().to_string();
                let content_type = response
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                let body = read_limited(response, crate::link_preview::MAX_PREVIEW_HTML_BYTES)
                    .await
                    .map_err(|error| Error::Fetch(error.to_string()))?;
                Ok(Page {
                    url,
                    content_type,
                    body: String::from_utf8_lossy(&body).into_owned(),
                })
            })
            .await
            .map_err(|_| Error::Fetch("link preview request timed out".into()))?
        })
    }
    fn thumbnail<'a>(
        &'a self,
        url: &'a str,
        width: u32,
    ) -> futures_util::future::BoxFuture<'a, Result<Vec<u8>, crate::link_preview::Error>> {
        use crate::link_preview::Error;
        Box::pin(async move {
            // The image request has the same time allowance as the page request.
            let limit = self.socket.inner.link_previews.timeout;
            let image = self.socket.link_preview_image(url, limit).await?;
            tokio::task::spawn_blocking(move || {
                crate::media::extract_image_thumb(std::io::Cursor::new(image), width)
            })
            .await
            .map_err(|error| Error::Image(error.to_string()))?
            .map(|thumbnail| thumbnail.jpeg)
            .map_err(|error| Error::Image(error.to_string()))
        })
    }
    fn upload<'a>(
        &'a self,
        url: &'a str,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<Option<crate::proto::message::ImageMessage>, crate::link_preview::Error>,
    > {
        Box::pin(async move {
            // Fetched here, so the image goes through the address checks.
            let limit = self.socket.inner.link_previews.timeout;
            let image = self.socket.link_preview_image(url, limit).await?;
            let request = crate::media::Request {
                input: crate::media::Input::Bytes(image.into()),
                payload: crate::media::Payload::Image(Default::default()),
                video_note: false,
            };
            let options = crate::media::PrepareOptions {
                media_type_override: Some(crate::media::MediaType::LinkThumbnail),
                ..Default::default()
            };
            let message = self
                .socket
                .prepare_media(&request, &options, self.media, false)
                .await
                .map_err(|error| crate::link_preview::Error::Image(error.to_string()))?;
            Ok(message.image_message.map(|image| *image))
        })
    }
}
/// A response body, cut off after `limit` bytes.
async fn read_limited(response: reqwest::Response, limit: usize) -> reqwest::Result<Vec<u8>> {
    use futures_util::StreamExt;
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        body.extend_from_slice(&chunk?);
        if body.len() >= limit {
            body.truncate(limit);
            break;
        }
    }
    Ok(body)
}
impl Socket {
    /// A preview image, fetched with the page's checks and time limit.
    async fn link_preview_image(
        &self,
        url: &str,
        limit: std::time::Duration,
    ) -> Result<Vec<u8>, crate::link_preview::Error> {
        use crate::link_preview::Error;
        let http = self.link_preview_http().await?;
        tokio::time::timeout(limit, async {
            let response = http.fetch_preview(url, limit).await?;
            response
                .bytes()
                .await
                .map(|bytes| bytes.to_vec())
                .map_err(|error| Error::Image(error.to_string()))
        })
        .await
        .map_err(|_| Error::Image("request timed out".into()))?
    }
    async fn link_preview_http(
        &self,
    ) -> Result<&crate::media::HttpClient, crate::link_preview::Error> {
        self.inner
            .media_http
            .get_or_try_init(|| async { crate::media::HttpClient::new() })
            .await
            .map_err(|error| crate::link_preview::Error::Fetch(error.to_string()))
    }
}

/// What upstream's association check reads from the content: `'image' in
/// content`, `'video' in content`, `ptv`, `gifPlayback`, `viewOnce`, an edit
/// and a broadcast destination. Prepared media (no upstream counterpart)
/// counts by its message.
fn sent_kind(
    destination: &str,
    content: &generation::Content,
    modifiers: &generation::Modifiers,
) -> messages::association::Sent {
    use crate::media::Payload;
    use generation::Content;
    let mut sent = messages::association::Sent {
        view_once: modifiers.view_once,
        edit: modifiers.edit.is_some(),
        broadcast: destination.ends_with("@broadcast"),
        ..Default::default()
    };
    match content {
        Content::Media(request) => match &request.payload {
            Payload::Image(_) => sent.image = true,
            Payload::Video(video) => {
                sent.video = true;
                sent.video_note_or_gif = request.video_note || video.gif_playback == Some(true);
            }
            _ => {}
        },
        Content::VideoNote(_) => {
            sent.video = true;
            sent.video_note_or_gif = true;
        }
        Content::PreparedMedia(message) => {
            sent.image = message.image_message.is_some();
            sent.video = message.video_message.is_some() || message.ptv_message.is_some();
            sent.video_note_or_gif = message.ptv_message.is_some()
                || message
                    .video_message
                    .as_ref()
                    .is_some_and(|v| v.gif_playback == Some(true));
        }
        _ => {}
    }
    sent
}

fn invalid_schedule(reason: &str) -> Error {
    scheduled::SendError::Invalid(reason.to_owned()).into()
}

/// Upstream 7.2.4's checks of `scheduledTimestamp` before the message is
/// generated.
fn check_schedule(
    destination: &str,
    content: &generation::Content,
    modifiers: &generation::Modifiers,
    timestamp: u64,
    status: bool,
) -> Result<(), Error> {
    if timestamp == 0 || timestamp > (1 << 53) - 1 {
        return Err(invalid_schedule(
            "scheduledTimestamp must be a Date or a time in unix seconds",
        ));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Error::Config)?
        .as_secs();
    if timestamp <= now {
        return Err(invalid_schedule(
            "A message can only be scheduled for a time in the future",
        ));
    }
    // WAWebIsScheduledMessagesAvailableForChat: not channels, bots, status or broadcasts.
    let jid = crate::jid::Jid::parse(destination);
    let chat = jid
        .as_ref()
        .is_some_and(|j| j.is_pn_user() || j.is_lid_user() || j.is_group());
    if !chat || jid.as_ref().is_some_and(|j| j.is_bot()) {
        return Err(invalid_schedule(
            "Messages can only be scheduled in individual chats and groups",
        ));
    }
    if matches!(content, generation::Content::Delete(_))
        || modifiers.edit.is_some()
        || modifiers.album_parent_key.is_some()
        || modifiers.association.is_some()
        || status
    {
        return Err(invalid_schedule(
            "Edits, deletes, associations and statuses cannot be scheduled",
        ));
    }
    Ok(())
}
