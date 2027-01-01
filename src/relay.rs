//! Recipient fanout and wire metadata used by the message relay orchestrator.
mod stanza;
mod transaction;
use crate::{
    binary::{BinaryNode, NodeContent},
    crypto,
    jid::Jid,
    messages, proto,
    signal::direct,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use indexmap::IndexMap;
use prost::Message as _;
pub use stanza::*;
pub use transaction::*;

/// Settings sent along with your own label in a group (upstream master
/// #3363, `MemberLabelOptions`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemberLabelOptions {
    /// Show the "Admin" badge next to your name on your messages, if you are
    /// an admin. Every label change sets it again, so leaving it out turns the
    /// badge off. WhatsApp Web ignores it.
    pub show_admin_badge: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Auth(#[from] crate::auth::Error),
    #[error(transparent)]
    Message(#[from] messages::Error),
    #[error(transparent)]
    Signal(#[from] crate::signal::Error),
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
    #[error(transparent)]
    Binary(#[from] crate::binary::Error),
    #[error("invalid recipient JID")]
    Recipient,
    #[error("missing signed device identity")]
    Identity,
    #[error("message patch failed: {0}")]
    Patch(String),
    #[error("All encryptions failed")]
    AllEncryptionsFailed { failures: Vec<RecipientFailure> },
    /// The server's ack for a send that waits for it carried an `error`
    /// (upstream 7.2.4's `waitForAck`: `Number(error) || 502`).
    #[error("Server rejected the message")]
    Rejected { status: u16 },
}
impl Error {
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Auth(e) => e.status_code(),
            Self::Binary(crate::binary::Error::Stanza { code, .. }) => {
                code.and_then(|n| n.try_into().ok())
            }
            Self::AllEncryptionsFailed { .. } => Some(500),
            Self::Rejected { status } => Some(*status),
            Self::Signal(e) => e.status_code(),
            _ => None,
        }
    }
}
type PatchCallback =
    dyn Fn(&proto::Message, Option<&[String]>) -> Result<Patch, Error> + Send + Sync;
/// Message patch executed on the relay blocking worker; see [`MessagePatch::new_async`]
/// for a hook that awaits.
/// Group payloads receive `None`; newsletters receive an empty recipient slice.
/// Do not access the same auth store or re-enter relay from this callback.
#[derive(Clone)]
pub struct MessagePatch(std::sync::Arc<PatchCallback>);
impl MessagePatch {
    pub fn new(
        callback: impl Fn(&proto::Message, Option<&[String]>) -> Result<Patch, Error>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self(std::sync::Arc::new(callback))
    }
    /// An asynchronous patch, as upstream allows the hook to return a promise.
    /// It is awaited on the relay blocking worker, so it must not wait on the
    /// relay it is patching.
    pub fn new_async<F, Fut>(callback: F) -> Self
    where
        F: Fn(proto::Message, Option<Vec<String>>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Patch, Error>>,
    {
        Self::new(move |message, recipients| {
            let runtime = tokio::runtime::Handle::try_current()
                .map_err(|_| Error::Patch("no async runtime for message patch".into()))?;
            runtime.block_on(callback(
                message.clone(),
                recipients.map(<[String]>::to_vec),
            ))
        })
    }
    pub fn apply(
        &self,
        message: &proto::Message,
        recipients: Option<&[String]>,
    ) -> Result<Patch, Error> {
        (self.0)(message, recipients)
    }
}
impl Default for MessagePatch {
    fn default() -> Self {
        Self::new(|message, _| Ok(Patch::Shared(Box::new(message.clone()))))
    }
}
impl std::fmt::Debug for MessagePatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessagePatch").finish_non_exhaustive()
    }
}
pub struct PatchedMessage {
    pub recipient_jid: Option<String>,
    pub message: proto::Message,
}
pub enum Patch {
    Shared(Box<proto::Message>),
    PerRecipient(Vec<PatchedMessage>),
}
/// The protocol message that sets the sender's member label in a group. The
/// label is cut to thirty UTF-16 units, as upstream's `slice(0, 30)`.
pub fn member_label_message(
    label: &str,
    timestamp_seconds: i64,
    options: &MemberLabelOptions,
) -> proto::Message {
    let mut units = 0;
    let label: String = label
        .chars()
        .take_while(|c| {
            units += c.len_utf16();
            units <= 30
        })
        .collect();
    proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(proto::message::protocol_message::Type::GroupMemberLabelChange as i32),
            member_label: Some(proto::MemberLabel {
                label: Some(label),
                label_timestamp: Some(timestamp_seconds),
                // Upstream master #3363: the phone app leaves it out when off,
                // and reads a missing value as off.
                show_admin_badge: options.show_admin_badge.then_some(true),
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}
/// The stanza child that marks a relay as a member-label update.
pub fn member_label_meta() -> BinaryNode {
    BinaryNode::new("meta")
        .attr("tag_reason", "user_update")
        .attr("appdata", "member_tag")
}
/// Upstream selects the per-recipient wrapper itself for reporting. That wrapper
/// has no root message context, so per-recipient patches suppress report tokens.
pub fn reporting_patch_message(patch: Patch) -> Option<proto::Message> {
    match patch {
        Patch::Shared(message) => Some(*message),
        Patch::PerRecipient(_) => None,
    }
}
#[derive(Debug)]
pub struct RecipientFailure {
    pub jid: String,
    pub error: Error,
}
#[derive(Debug, Default)]
pub struct ParticipantNodes {
    pub nodes: Vec<BinaryNode>,
    pub should_include_device_identity: bool,
    pub failures: Vec<RecipientFailure>,
}
pub trait Encryptor {
    fn encrypt(&self, jid: &str, data: &[u8]) -> Result<direct::Encrypted, Error>;
}
impl Encryptor for direct::Repository {
    fn encrypt(&self, jid: &str, data: &[u8]) -> Result<direct::Encrypted, Error> {
        Ok(self.encrypt(jid, data)?)
    }
}

/// The future-proof wrappers upstream unwraps, in its priority order
/// (`getFutureProofMessage`, upstream master #3309 de04b4d6, which follows
/// WAWebFutureproofProtoUtils). `forwardedInteractiveA2UiMessage` (c97a095e)
/// is not in our schema yet.
macro_rules! future_proof_wrapper {
    ($message:expr, $as:ident) => {
        $message
            .ephemeral_message
            .$as()
            .or($message.view_once_message.$as())
            .or($message.document_with_caption_message.$as())
            .or($message.view_once_message_v2.$as())
            .or($message.view_once_message_v2_extension.$as())
            .or($message.edited_message.$as())
            .or($message.group_mentioned_message.$as())
            .or($message.bot_invoke_message.$as())
            .or($message.lottie_sticker_message.$as())
            .or($message.associated_child_message.$as())
            .or($message.poll_creation_option_image_message.$as())
            .or($message.poll_creation_message_v4.$as())
            .or($message.group_status_message.$as())
            .or($message.group_status_message_v2.$as())
            .or($message.limit_sharing_message.$as())
            .or($message.question_message.$as())
            .or($message.bot_forwarded_message.$as())
            .or($message.question_reply_message.$as())
            .or($message.newsletter_admin_profile_message.$as())
            .or($message.spoiler_message.$as())
            .or($message.newsletter_admin_profile_status_message.$as())
            .or($message.newsletter_scheduled_message.$as())
            .or($message.acp2_setting_message.$as())
            // Stickers with sound and their packs, wrapped so that older clients skip them.
            .or($message.audio_sticker_message.$as())
            .or($message.bot_group_participant_message.$as())
            .or($message.audio_sticker_pack_message.$as())
    };
}

/// Upstream's `getFutureProofMessage`: the wrapper around the real content
/// of a message, if it has one.
pub fn future_proof_wrapper(
    message: &proto::Message,
) -> Option<&proto::message::FutureProofMessage> {
    future_proof_wrapper!(message, as_deref)
}

/// [`future_proof_wrapper`], mutable.
pub(crate) fn future_proof_wrapper_mut(
    message: &mut proto::Message,
) -> Option<&mut proto::message::FutureProofMessage> {
    future_proof_wrapper!(message, as_deref_mut)
}

/// Unwrap at most five future-proof layers, in the upstream priority order.
pub fn normalize(mut message: Option<&proto::Message>) -> Option<&proto::Message> {
    for _ in 0..5 {
        let content = message?;
        let Some(wrapper) = future_proof_wrapper(content) else {
            break;
        };
        message = wrapper.message.as_deref();
    }
    message
}

/// [`normalize`], mutable. A wrapper without a message leaves no content,
/// as upstream's.
pub fn normalize_mut(mut message: &mut proto::Message) -> Option<&mut proto::Message> {
    for _ in 0..5 {
        if future_proof_wrapper(message).is_none() {
            break;
        }
        message = future_proof_wrapper_mut(message)?.message.as_deref_mut()?;
    }
    Some(message)
}

/// Upstream's `isViewOnceContent` (#3309): view-once media at this level, or
/// inside the first future-proof wrapper, or else inside `deviceSentMessage`,
/// at any depth (a message nests at most about 100 deep before prost refuses
/// to decode it; deeper is taken as not view once).
pub fn is_view_once_content(message: Option<&proto::Message>) -> bool {
    let mut message = message;
    for _ in 0..128 {
        let Some(m) = message else {
            return false;
        };
        if m.view_once_message.is_some()
            || m.view_once_message_v2.is_some()
            || m.view_once_message_v2_extension.is_some()
        {
            return true;
        }
        if m.image_message.as_ref().and_then(|i| i.view_once) == Some(true)
            || m.video_message.as_ref().and_then(|v| v.view_once) == Some(true)
            || m.audio_message.as_ref().and_then(|a| a.view_once) == Some(true)
        {
            return true;
        }
        message = future_proof_wrapper(m)
            .and_then(|w| w.message.as_deref())
            .or_else(|| {
                m.device_sent_message
                    .as_deref()
                    .and_then(|d| d.message.as_deref())
            });
    }
    false
}
/// Whether a device is one of this account's. LIDs are compared with our LID
/// and phone numbers with our number: a number can share its digits with our
/// LID (upstream 7.2.1, #3025).
pub fn is_own_device(device: &Jid, me: &str, me_lid: Option<&str>) -> Result<bool, Error> {
    let own = if device.is_lid_user() || device.is_hosted_lid_user() {
        me_lid.and_then(Jid::parse)
    } else {
        Some(Jid::parse(me).ok_or(Error::Recipient)?)
    };
    Ok(own.is_some_and(|own| own.user == device.user))
}
/// Upstream 7.3.1's `getMediaType`, which before #3313 decided the stanza's
/// `type`. Nothing in the library reads it since R26, when a channel post's
/// `mediatype` moved to [`enc_media_type`] as upstream master's did; kept for
/// callers.
/// An album's parent is media too (upstream 7.2.2, #3119): groups reject it as a
/// text stanza once its `<enc>` says `collection`.
pub fn media_type(message: &proto::Message) -> &'static str {
    if message.album_message.is_some() {
        "collection"
    } else if message.image_message.is_some() {
        "image"
    } else if let Some(video) = &message.video_message {
        if video.gif_playback == Some(true) {
            "gif"
        } else {
            "video"
        }
    } else if let Some(audio) = &message.audio_message {
        if audio.ptt == Some(true) {
            "ptt"
        } else {
            "audio"
        }
    } else if message.contact_message.is_some() {
        "vcard"
    } else if message.document_message.is_some() {
        "document"
    } else if message.contacts_array_message.is_some() {
        "contact_array"
    } else if message.live_location_message.is_some() {
        "livelocation"
    } else if message.sticker_message.is_some() {
        "sticker"
    } else if message.sticker_pack_message.is_some() {
        // Upstream 7.2.4 (#3180): WhatsApp Web sends packs as media stanzas.
        "sticker_pack"
    } else if message.list_message.is_some() {
        "list"
    } else if message.list_response_message.is_some() {
        "list_response"
    } else if message.buttons_response_message.is_some() {
        "buttons_response"
    } else if message.order_message.is_some() {
        "order"
    } else if message.product_message.is_some() {
        "product"
    } else if message.interactive_response_message.is_some() {
        "native_flow_response"
    } else if message.group_invite_message.is_some() {
        "url"
    } else {
        ""
    }
}
/// The `mediatype` of `<enc>`: WhatsApp Web unwraps the message before picking it
/// (upstream 7.2.1's `getEncMediaType`, #3090), and some recipients never
/// acknowledge wrapped media sent without it. Since upstream master #3313
/// (dbc03174) it also decides the stanza's `type` ([`message_type`]).
pub fn enc_media_type(message: &proto::Message) -> &'static str {
    fn pick(message: Option<&proto::Message>, depth: u8) -> &'static str {
        // Guards against a maliciously deep message.
        const MAX_DEPTH: u8 = 10;
        let Some(m) = message.filter(|_| depth <= MAX_DEPTH) else {
            return "";
        };
        if let Some(sent) = &m.device_sent_message {
            return pick(sent.message.as_deref(), depth + 1);
        }
        let wrapper = m
            .ephemeral_message
            .as_deref()
            .or(m.group_mentioned_message.as_deref())
            .or(m.view_once_message_v2_extension.as_deref())
            .or(m.view_once_message.as_deref())
            .or(m.view_once_message_v2.as_deref())
            .or(m.document_with_caption_message.as_deref())
            .or(m.spoiler_message.as_deref())
            .or(m.bot_invoke_message.as_deref())
            .or(m.associated_child_message.as_deref())
            .or(m.poll_creation_option_image_message.as_deref())
            // Group status posts (upstream master 799ed30304, ported early): without this,
            // a media group status goes out with no `mediatype` and the server fans it out to
            // nobody (seen live on 2026-12-28).
            .or(m.group_status_message_v2.as_deref())
            .or(m.group_status_message.as_deref());
        if let Some(wrapper) = wrapper {
            return pick(wrapper.message.as_deref(), depth + 1);
        }
        if m.image_message.is_some() {
            "image"
        } else if m.instant_image_message.is_some() {
            "instant_image"
        } else if m.instant_video_message.is_some() {
            "instant_video"
        } else if m.sticker_message.is_some() {
            "sticker"
        } else if m.sticker_pack_message.is_some() || m.audio_sticker_pack_message.is_some() {
            "sticker_pack"
        } else if m.lottie_sticker_message.is_some() || m.audio_sticker_message.is_some() {
            "sticker"
        } else if let Some(location) = &m.location_message {
            if location.is_live == Some(true) {
                "livelocation"
            } else {
                "location"
            }
        } else if m.live_location_message.is_some() {
            "livelocation"
        } else if m.contact_message.is_some() {
            "vcard"
        } else if m.contacts_array_message.is_some() {
            "contact_array"
        } else if m.document_message.is_some() {
            "document"
        } else if let Some(audio) = &m.audio_message {
            if audio.ptt == Some(true) {
                "ptt"
            } else {
                "audio"
            }
        } else if let Some(video) = &m.video_message {
            if video.gif_playback == Some(true) {
                "gif"
            } else {
                "video"
            }
        } else if m.ptv_message.is_some() {
            "ptv"
        } else if m.buttons_response_message.is_some() {
            "buttons_response"
        } else if m.list_message.is_some() {
            "list"
        } else if m.list_response_message.is_some() {
            "list_response"
        } else if m.order_message.is_some() {
            "order"
        } else if m.product_message.is_some() {
            "product"
        } else if m.group_invite_message.is_some() || m.event_invite_message.is_some() {
            "url"
        } else if m.interactive_response_message.is_some() {
            "native_flow_response"
        } else if m.message_history_bundle.is_some() {
            "group_history"
        } else if m.music_message.is_some() {
            "music"
        } else if m.album_message.is_some() {
            "collection"
        } else if m
            .extended_text_message
            .as_ref()
            .and_then(|text| text.matched_text.as_deref())
            .is_some_and(|text| !crate::channels::js_trim(text).is_empty())
        {
            // A text with a link preview (upstream master #3396f, 2655567):
            // `matchedText` is the link the preview belongs to.
            "url"
        } else if m.protocol_message.as_ref().is_some_and(|p| {
            p.r#type == Some(proto::message::protocol_message::Type::ChatThemeSetting as i32)
        }) {
            // Upstream master #3340 (only this line of it): Android drops a
            // chat theme whose stanza is not `type="media"` `mediatype="chat_theme"`.
            "chat_theme"
        } else {
            let container = m
                .question_message
                .as_deref()
                .or(m.question_reply_message.as_deref())
                .or(m.newsletter_admin_profile_message.as_deref());
            pick(container.and_then(|c| c.message.as_deref()), depth + 1)
        }
    }
    pick(Some(message), 0)
}
fn secret_type(
    message: &proto::Message,
    kind: proto::message::secret_encrypted_message::SecretEncType,
) -> bool {
    message
        .secret_encrypted_message
        .as_ref()
        .is_some_and(|secret| secret.secret_enc_type == Some(kind as i32))
}
pub fn message_type(message: Option<&proto::Message>) -> &'static str {
    use proto::message::secret_encrypted_message::SecretEncType;
    let Some(message) = normalize(message) else {
        return "text";
    };
    if message.reaction_message.is_some() || message.enc_reaction_message.is_some() {
        "reaction"
    } else if message.poll_creation_message.is_some()
        || message.poll_creation_message_v2.is_some()
        || message.poll_creation_message_v3.is_some()
        || message.poll_creation_message_v5.is_some()
        || message.poll_creation_message_v6.is_some()
        || message.poll_update_message.is_some()
        // Upstream 7.3.1 (28914faf): a poll option addition is a poll; a
        // receiver that doesn't know it takes it as text. A poll edit too.
        || secret_type(message, SecretEncType::PollAddOption)
        || secret_type(message, SecretEncType::PollEdit)
    {
        "poll"
    } else if message.event_message.is_some()
        || message.enc_event_response_message.is_some()
        || secret_type(message, SecretEncType::EventEdit)
    {
        // Upstream 7.3.1 (34ec72ed): an event answer is an event, and an
        // event edit.
        "event"
    } else if !enc_media_type(message).is_empty() {
        // Upstream master #3313 (dbc03174): the type follows `<enc mediatype>`,
        // so locations, video notes, instant media, lottie and audio stickers,
        // music, event invites and wrapped media are `media`.
        "media"
    } else {
        "text"
    }
}
pub fn participant_hash_v2(participants: &mut [String]) -> String {
    participants.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    let hash = STANDARD.encode(crypto::sha256(participants.join("").as_bytes()));
    format!("2:{}", &hash[..6])
}
pub fn device_sent_message(destination: &str, message: &proto::Message) -> proto::Message {
    proto::Message {
        device_sent_message: Some(Box::new(proto::message::DeviceSentMessage {
            destination_jid: Some(destination.into()),
            message: Some(Box::new(message.clone())),
            phash: None,
        })),
        message_context_info: message.message_context_info.clone(),
        ..Default::default()
    }
}
pub fn encode_device_identity(
    account: &proto::AdvSignedDeviceIdentity,
    include_signature_key: bool,
) -> Vec<u8> {
    let mut account = account.clone();
    if !include_signature_key
        || account
            .account_signature_key
            .as_ref()
            .is_none_or(Vec::is_empty)
    {
        account.account_signature_key = None;
    }
    account.encode_to_vec()
}
pub fn encode_newsletter_message(message: &proto::Message) -> Vec<u8> {
    message.encode_to_vec()
}

pub struct Fanout<'a> {
    pub recipients: &'a [String],
    pub message: &'a proto::Message,
    pub me: &'a str,
    pub me_lid: Option<&'a str>,
    pub extra_attrs: &'a IndexMap<String, String>,
    pub device_sent_message: Option<&'a proto::Message>,
}
pub fn create_participant_nodes(
    input: Fanout<'_>,
    repository: &impl Encryptor,
) -> Result<ParticipantNodes, Error> {
    create_participant_nodes_patched(input, repository, |message, _| {
        Ok(Patch::Shared(Box::new(message.clone())))
    })
}
pub fn create_participant_nodes_patched(
    input: Fanout<'_>,
    repository: &impl Encryptor,
    patch: impl FnOnce(&proto::Message, &[String]) -> Result<Patch, Error>,
) -> Result<ParticipantNodes, Error> {
    create_participant_nodes_with(input, repository, patch, || {
        let mut byte = [0];
        getrandom::fill(&mut byte).map_err(|_| crypto::Error::Random)?;
        Ok(byte[0])
    })
}
/// Patches once and supports per-recipient payloads. Own-device DSM replaces the patch,
/// except for the exact sender device. Partial failures preserve other recipients.
/// Database-backed encryptors serialize ratchet counters; invoke on a blocking executor.
pub fn create_participant_nodes_with(
    input: Fanout<'_>,
    repository: &impl Encryptor,
    patch: impl FnOnce(&proto::Message, &[String]) -> Result<Patch, Error>,
    mut random_byte: impl FnMut() -> Result<u8, crypto::Error>,
) -> Result<ParticipantNodes, Error> {
    let mut result = ParticipantNodes {
        nodes: vec![],
        should_include_device_identity: false,
        failures: vec![],
    };
    if input.recipients.is_empty() {
        return Ok(result);
    }
    let patch = patch(input.message, input.recipients)?;
    let patched: Vec<_> = match &patch {
        Patch::Shared(message) => input
            .recipients
            .iter()
            .map(|jid| (Some(jid.as_str()), message.as_ref()))
            .collect(),
        Patch::PerRecipient(messages) => messages
            .iter()
            .map(|item| (item.recipient_jid.as_deref(), &item.message))
            .collect(),
    };
    for (jid, patched_message) in patched {
        let Some(jid) = jid.filter(|j| !j.is_empty()) else {
            continue;
        };
        let encryption = (|| {
            let mut message = patched_message;
            if let Some(dsm) = input.device_sent_message {
                let target = Jid::parse(jid).ok_or(Error::Recipient)?;
                let own = is_own_device(&target, input.me, input.me_lid)?;
                let exact = jid == input.me || input.me_lid == Some(jid);
                if own && !exact {
                    message = dsm;
                }
            }
            let bytes = messages::pad_with_byte(&message.encode_to_vec(), random_byte()?);
            let encrypted = repository.encrypt(jid, &bytes)?;
            if encrypted.kind == direct::MessageType::PreKey {
                result.should_include_device_identity = true;
            }
            let mut enc = BinaryNode::new("enc").attr("v", "2").attr(
                "type",
                if encrypted.kind == direct::MessageType::PreKey {
                    "pkmsg"
                } else {
                    "msg"
                },
            );
            enc.attrs.extend(input.extra_attrs.clone());
            Ok::<_, Error>(BinaryNode::new("to").attr("jid", jid).with_content(
                NodeContent::Children(vec![
                    enc.with_content(NodeContent::Bytes(encrypted.ciphertext)),
                ]),
            ))
        })();
        match encryption {
            Ok(node) => result.nodes.push(node),
            Err(error) => result.failures.push(RecipientFailure {
                jid: jid.into(),
                error,
            }),
        }
    }
    if result.nodes.is_empty() {
        return Err(Error::AllEncryptionsFailed {
            failures: result.failures,
        });
    }
    Ok(result)
}

type LookupFuture = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Option<proto::Message>, Error>> + Send>,
>;
type LookupCallback = dyn Fn(proto::MessageKey) -> LookupFuture + Send + Sync;
/// Async fallback for retry messages absent from the recent-message cache.
#[derive(Clone)]
pub struct MessageLookup(std::sync::Arc<LookupCallback>);
impl MessageLookup {
    pub fn new<F, Fut>(callback: F) -> Self
    where
        F: Fn(proto::MessageKey) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Option<proto::Message>, Error>> + Send + 'static,
    {
        Self(std::sync::Arc::new(move |key| Box::pin(callback(key))))
    }
    pub async fn get(&self, key: proto::MessageKey) -> Result<Option<proto::Message>, Error> {
        (self.0)(key).await
    }
}
impl Default for MessageLookup {
    fn default() -> Self {
        Self::new(|_| async { Ok(None) })
    }
}
impl std::fmt::Debug for MessageLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageLookup").finish_non_exhaustive()
    }
}
