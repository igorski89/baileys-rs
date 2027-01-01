use super::{Error, Field, Options, disappearing_setting, forward, from_content};
use crate::{crypto, messages, proto, reporting};
use std::{
    future::Future,
    pin::Pin,
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};

pub type HookFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;
/// Async enrichment plus clock/entropy hooks. Thumbnail hooks fetch the actual image bytes.
/// Link-preview failures are suppressed; thumbnail and call-link errors propagate.
pub trait ContentHooks: Send + Sync {
    fn prepare_media<'a>(
        &'a self,
        _request: &'a crate::media::Request,
        _options: &'a crate::media::PrepareOptions,
    ) -> HookFuture<'a, proto::Message> {
        Box::pin(async { Err(crate::media::Error::UploadUnavailable.into()) })
    }
    /// Read and check a sticker's sound (upstream 7.3.1's `readStickerSound`).
    fn read_sticker_sound<'a>(
        &'a self,
        input: &'a crate::media::Input,
        options: &'a crate::media::PrepareOptions,
    ) -> HookFuture<'a, crate::media::StickerSound> {
        Box::pin(async move {
            let http = crate::media::HttpClient::new()?;
            Ok(crate::media::read_sticker_sound(input, &http, options).await?)
        })
    }
    /// Zip, encrypt and upload a sticker pack (upstream 7.3.1's
    /// `prepareStickerPackMessage`); the socket does it with its uploader.
    fn prepare_sticker_pack<'a>(
        &'a self,
        _pack: &'a crate::media::StickerPack,
        _options: &'a crate::media::PrepareOptions,
    ) -> HookFuture<'a, proto::message::StickerPackMessage> {
        Box::pin(async { Err(crate::media::Error::UploadUnavailable.into()) })
    }
    fn link_preview(&self, _url: String) -> HookFuture<'_, Option<LinkPreview>> {
        Box::pin(async { Ok(None) })
    }
    fn invite_thumbnail(&self, _jid: String) -> HookFuture<'_, Option<Vec<u8>>> {
        Box::pin(async { Ok(None) })
    }
    fn call_link(&self, _kind: CallKind, _start_time: i64) -> HookFuture<'_, Option<String>> {
        Box::pin(async { Ok(None) })
    }
    fn now_ms(&self) -> Result<i64, Error> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::Hook(e.to_string()))?;
        now.as_millis()
            .try_into()
            .map_err(|_| Error::Hook("timestamp overflow".into()))
    }
    fn message_secret(&self) -> Result<Vec<u8>, Error> {
        let mut secret = vec![0; 32];
        getrandom::fill(&mut secret).map_err(|_| messages::Error::Crypto(crypto::Error::Random))?;
        Ok(secret)
    }
    /// The IV of an add-on this account encrypts with a parent message's
    /// secret (a vote, an event answer, a poll option): 12 random bytes.
    fn addon_iv(&self) -> Result<[u8; 12], Error> {
        let mut iv = [0; 12];
        getrandom::fill(&mut iv).map_err(|_| messages::Error::Crypto(crypto::Error::Random))?;
        Ok(iv)
    }
}
#[derive(Debug, Default)]
pub struct DefaultContentHooks;
impl ContentHooks for DefaultContentHooks {}

/// Cloneable socket configuration for asynchronous content enrichment.
#[derive(Clone)]
pub struct GenerationHooks(std::sync::Arc<dyn ContentHooks>);
impl GenerationHooks {
    pub fn new(hooks: impl ContentHooks + 'static) -> Self {
        Self(std::sync::Arc::new(hooks))
    }
    pub fn get(&self) -> &dyn ContentHooks {
        self.0.as_ref()
    }
}
impl Default for GenerationHooks {
    fn default() -> Self {
        Self::new(DefaultContentHooks)
    }
}
impl std::fmt::Debug for GenerationHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationHooks").finish_non_exhaustive()
    }
}

#[derive(Debug, Default, Clone)]
pub struct LinkPreview {
    pub matched_text: Option<String>,
    pub jpeg_thumbnail: Option<Vec<u8>>,
    pub description: Option<String>,
    pub title: Option<String>,
    pub high_quality_thumbnail: Option<proto::message::ImageMessage>,
}
#[derive(Debug, Default, Clone)]
pub enum Preview {
    #[default]
    Automatic,
    Disabled,
    Provided(Box<LinkPreview>),
}
#[derive(Debug, Default, Clone)]
pub struct Text {
    pub text: String,
    pub link_preview: Preview,
}
#[derive(Debug, Clone)]
pub enum Color {
    Hex(String),
    /// An ARGB number; 0 counts as a color.
    Number(f64),
}
#[derive(Debug, Default, Clone)]
pub struct ContentOptions {
    pub media: crate::media::PrepareOptions,
    pub background_color: Option<Color>,
    pub font: Option<i32>,
    /// Send a sticker that carries a sound (a forward, prepared media) as
    /// upstream 7.3.1 does (#3105): wrapped in `audioStickerMessage`, and
    /// without its sound to a channel, status or bot (`media.destination`).
    /// Without it such a sticker goes as it is, as before. A
    /// [`Content::SoundSticker`] is wrapped either way. The socket's sends
    /// always set it, as upstream.
    pub sound_sticker_forwards: bool,
}
/// A sticker with a sound (upstream 7.3.1's `sticker` with `sound`, #3105).
#[derive(Debug, Clone)]
pub struct SoundSticker {
    pub input: crate::media::Input,
    /// The sticker's other fields, as for [`crate::media::Payload::Sticker`].
    pub sticker: Box<proto::message::StickerMessage>,
    /// Ogg Opus or MP4/M4A, at most 1 MB and 30 seconds.
    pub sound: crate::media::Input,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKind {
    Audio,
    Video,
}
#[derive(Debug, Default, Clone)]
pub struct Event {
    pub name: String,
    pub description: Option<String>,
    pub start_time: i64,
    pub end_time: Option<i64>,
    pub location: Option<Box<proto::message::LocationMessage>>,
    pub call: Option<CallKind>,
    pub is_canceled: Option<bool>,
    pub is_schedule_call: Option<bool>,
    pub extra_guests_allowed: Option<bool>,
    pub message_secret: Option<Vec<u8>>,
    /// Remind guests this many seconds before the event starts (upstream
    /// 7.3.1's `reminderOffsetSec`, 34ec72ed); 0 or more.
    pub reminder_offset_sec: Option<i64>,
}
/// The key of the message an add-on answers, with the JID alternates
/// upstream's keys carry (`remoteJidAlt`, `participantAlt`), which
/// `MessageKey` cannot.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct AddonKey {
    pub key: proto::MessageKey,
    pub remote_jid_alt: Option<String>,
    pub participant_alt: Option<String>,
}
impl From<proto::MessageKey> for AddonKey {
    fn from(key: proto::MessageKey) -> Self {
        Self {
            key,
            ..Default::default()
        }
    }
}
/// A vote in a poll, as upstream 7.3.1's `pollVote` (34ec72ed): the socket
/// finds the poll's secret (when not given) and the JIDs the vote is bound
/// to. Only through `Socket::send_message`.
#[derive(Debug, Default, Clone)]
pub struct AnswerPoll {
    /// Key of the poll creation message.
    pub key: AddonKey,
    /// The chosen options, which replace an earlier vote; an empty list
    /// removes it. `None` is upstream's "not an array".
    pub selected_options: Option<Vec<messages::addon_send::VoteOption>>,
    /// The poll's 32-byte secret; looked up when `None`.
    pub message_secret: Option<Vec<u8>>,
}
/// An answer to an event, as upstream 7.3.1's `eventResponse` (34ec72ed).
/// Only through `Socket::send_message`.
#[derive(Debug, Default, Clone)]
pub struct AnswerEvent {
    /// Key of the event message.
    pub key: AddonKey,
    /// `going`, `notGoing` or `maybe`, checked after the secret is found, as
    /// upstream does.
    pub response: String,
    /// People brought along, for events that allow it: a whole number, 0 or
    /// more.
    pub extra_guest_count: Option<f64>,
    /// The event's 32-byte secret; looked up when `None`.
    pub message_secret: Option<Vec<u8>>,
}
/// A new option for a group poll, as upstream 7.3.1's `addPollOption`
/// (28914faf). Only through `Socket::send_message`.
#[derive(Debug, Default, Clone)]
pub struct AddPollOption {
    /// Key of the poll creation message.
    pub key: AddonKey,
    /// At most 255 characters.
    pub option_name: String,
    /// The poll's 32-byte secret; looked up when `None`.
    pub message_secret: Option<Vec<u8>>,
}
/// Upstream's refusal of a negative or fractional `reminderOffsetSec`.
pub(crate) const REMINDER_OFFSET: &str =
    "event.reminderOffsetSec must be a whole number of seconds, 0 or more";
#[derive(Debug, Default, Clone)]
pub struct Poll {
    pub name: String,
    pub values: Vec<String>,
    pub selectable_count: Option<i64>,
    pub to_announcement_group: bool,
    pub message_secret: Option<Vec<u8>>,
    /// Upstream 7.3.1's `contentType` (7.1.1, da03989): `Image` makes an
    /// image poll, which needs `option_image_hashes`; each option image is
    /// then sent with a `MEDIA_POLL` [`Association`] to the poll. Written as
    /// `pollContentType` when set (`Text` too).
    pub content_type: Option<proto::message::PollContentType>,
    /// Upstream's `optionImageHashes`: the SHA-256 digest of each option's
    /// image file, in the order of `values`. Required with an `Image`
    /// content type, and refused without one (400), as upstream does.
    pub option_image_hashes: Option<Vec<Vec<u8>>>,
}
/// Upstream's refusal of an image poll without one 32-byte digest per option.
pub(crate) const POLL_IMAGE_HASHES: &str = "Provide one SHA-256 image digest per image poll option";
/// A vote on a poll, encrypted with the poll's secret. Upstream generates no
/// votes; this follows the voter's client (see `encrypt_poll_vote`).
#[derive(Debug, Default, Clone)]
pub struct PollVote {
    /// The poll creation message's key, as this account sees it.
    pub poll_key: proto::MessageKey,
    /// Deviceless JIDs of the poll's creator and of this account, both in
    /// the chat's addressing mode (LID or phone number).
    pub poll_creator_jid: String,
    pub voter_jid: String,
    /// The poll's `messageContextInfo.messageSecret`.
    pub message_secret: Vec<u8>,
    /// The chosen option names; none withdraws the vote.
    pub selected_options: Vec<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disappearing {
    Enabled,
    Disabled,
    Seconds(u32),
}
impl Disappearing {
    pub fn expiration(self) -> u32 {
        match self {
            Self::Enabled => 604800,
            Self::Disabled => 0,
            Self::Seconds(seconds) => seconds,
        }
    }
}
#[derive(Debug, Clone)]
pub enum Content {
    Text(Box<Text>),
    Contacts(Box<proto::message::ContactsArrayMessage>),
    Location(Box<proto::message::LocationMessage>),
    Reaction(Box<proto::message::ReactionMessage>),
    Delete(proto::MessageKey),
    Forward {
        message: Box<proto::WebMessageInfo>,
        force: bool,
    },
    Disappearing(Disappearing),
    GroupInvite(Box<proto::message::GroupInviteMessage>),
    Pin {
        key: proto::MessageKey,
        kind: i32,
        duration_seconds: Option<u32>,
    },
    TemplateButtonReply {
        id: String,
        display_text: String,
        index: u32,
    },
    ButtonReply {
        id: String,
        display_text: String,
    },
    ListReply(Box<proto::message::ListResponseMessage>),
    Event(Box<Event>),
    Poll(Box<Poll>),
    PollVote(Box<PollVote>),
    /// Keep a message in a chat with disappearing messages, or (`undo`) let
    /// it disappear again: upstream 7.3.1's `keep` and `unkeep` (34ec72ed).
    Keep {
        key: AddonKey,
        undo: bool,
    },
    /// Upstream 7.3.1's `pollVote`; see [`AnswerPoll`].
    AnswerPoll(Box<AnswerPoll>),
    /// Upstream 7.3.1's `eventResponse`; see [`AnswerEvent`].
    AnswerEvent(Box<AnswerEvent>),
    /// Upstream 7.3.1's `addPollOption`; see [`AddPollOption`].
    AddPollOption(Box<AddPollOption>),
    Album {
        expected_image_count: Option<u32>,
        expected_video_count: Option<u32>,
    },
    SharePhoneNumber,
    RequestPhoneNumber,
    /// Ask the recipient to share their location (upstream 7.3.0's
    /// `requestLocation`, 8f3acd03).
    RequestLocation,
    LimitSharing(bool),
    /// Media already prepared by an external uploader; built-in preparation remains separate.
    PreparedMedia(Box<proto::Message>),
    Media(Box<crate::media::Request>),
    /// A sticker that plays a sound (upstream 7.3.1, #3105): both files are
    /// uploaded and the sticker goes wrapped in `audioStickerMessage`.
    /// Refused (400) for channels, statuses and bots, and for a sound that
    /// isn't Ogg Opus or MP4/M4A, over 1 MB or over 30 seconds.
    SoundSticker(Box<SoundSticker>),
    /// A sticker pack (upstream 7.3.1, #3180); see [`crate::media::StickerPack`].
    StickerPack(Box<crate::media::StickerPack>),
    /// A video note (`{video, ptv: true}`). Upstream master #3396e (331c439):
    /// it goes the ordinary video path, so the caller's fields (caption,
    /// seconds, thumbnail, size, `contextInfo`, ...) are sent as for a video,
    /// and the message becomes `ptvMessage`.
    VideoNote {
        input: crate::media::Input,
        fields: Box<proto::message::VideoMessage>,
    },
    Product {
        image: crate::media::Input,
        template: Box<proto::message::ProductMessage>,
    },
}
impl Content {
    /// A video note with no fields of the caller's.
    pub fn video_note(input: crate::media::Input) -> Self {
        Self::VideoNote {
            input,
            fields: Box::default(),
        }
    }
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(Box::new(Text {
            text: text.into(),
            ..Default::default()
        }))
    }
}

macro_rules! context_patch_fields {
    ($($variant:ident, $field:ident, $kind:ident;)*) => {
        /// Fields that can be explicitly cleared while merging context metadata.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum ContextField { $($variant,)* }
        impl ContextField {
            /// Every field with its protobuf field name.
            pub const ALL: &'static [(Self, &'static str)] = &[$((Self::$variant, stringify!($field)),)*];
        }
        impl ContextPatch {
            fn apply(&self, target: &mut proto::ContextInfo) {
                $(context_patch_fields!(@merge target, self.value, $field, $kind);)*
                for field in &self.clear_fields {
                    match field { $(ContextField::$variant => target.$field = Default::default(),)* }
                }
            }
        }
    };
    (@merge $target:ident, $value:expr, $field:ident, optional) => {
        if $value.$field.is_some() { $target.$field = $value.$field.clone(); }
    };
    (@merge $target:ident, $value:expr, $field:ident, repeated) => {
        if !$value.$field.is_empty() { $target.$field = $value.$field.clone(); }
    };
}
/// Optional populated fields replace existing values; nonempty lists replace whole lists.
/// Use clear_fields for explicit nulls or empty lists that typed protobufs cannot distinguish.
#[derive(Debug, Default, Clone)]
pub struct ContextPatch {
    pub value: proto::ContextInfo,
    pub clear_fields: Vec<ContextField>,
}
include!("context_fields.rs");
#[derive(Debug, Default, Clone)]
pub struct Modifiers {
    pub view_once: bool,
    pub mentions: Vec<String>,
    pub mention_all: bool,
    pub edit: Option<proto::MessageKey>,
    pub context: Option<ContextPatch>,
    pub album_parent_key: Option<proto::MessageKey>,
    /// Upstream 7.3.1's `association` option: link this message to one sent
    /// before (an HD copy, an album's image, an image poll's option). Written
    /// by the socket's `send_message` after generation, as upstream does;
    /// content generation itself ignores it.
    pub association: Option<crate::messages::association::Association>,
}

// JS \s excludes U+0085 and includes the byte-order mark; preserve that character set.
const SPACE: &str =
    r"\x09-\x0d \u{00a0}\u{1680}\u{2000}-\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}\u{feff}";
/// The server of a deviceless JID: its text after the `@`.
fn server(jid: &str) -> &str {
    jid.split_once('@').map_or("", |(_, server)| server)
}
fn js_space(c: char) -> bool {
    matches!(c, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}
/// Return the first URL matched by the upstream HTTPS/domain expression.
pub fn extract_url(text: &str) -> Option<&str> {
    static REGEX: OnceLock<(regex::Regex, regex::Regex)> = OnceLock::new();
    let (url, auth) = REGEX.get_or_init(|| {
        (
            regex::Regex::new(&format!(
                r"https://[a-zA-Z0-9.-]+\.[a-zA-Z]{{2,}}(:[0-9]+)?(/[^{}]*)?",
                SPACE
            ))
            .expect("URL pattern"),
            regex::Regex::new(&format!(r"^[^:@/{}]+:[^:@/{}]+@", SPACE, SPACE))
                .expect("auth pattern"),
        )
    });
    url.find_iter(text)
        .find(|m| !auth.is_match(&text[m.start() + 8..]))
        .map(|m| m.as_str())
}
/// Upstream strings use permissive hexadecimal prefix parsing; a number is taken
/// as an unsigned 32-bit ARGB value (`color >>> 0`, upstream 7.3.0).
pub fn color_argb(color: &Color) -> Option<u32> {
    let value = match color {
        Color::Number(n) => return Some(js_uint32(*n)),
        Color::Hex(value) => value,
    };
    if value.is_empty() {
        return None;
    }
    let mut text = value.trim_matches(js_space).replacen('#', "", 1);
    if text.encode_utf16().count() <= 6 {
        text = format!("FF{}{}", "0".repeat(6 - text.encode_utf16().count()), text);
    }
    let mut digits = text.trim_start_matches(js_space);
    let negative = digits.starts_with('-');
    if digits.starts_with(['-', '+']) {
        digits = &digits[1..];
    }
    if digits.starts_with("0x") || digits.starts_with("0X") {
        digits = &digits[2..];
    }
    // Convert the complete hex integer once, preserving JS Number rounding before uint32.
    let mut integer = 0u128;
    for digit in digits.chars().map_while(|c| c.to_digit(16)) {
        let Some(next) = integer
            .checked_mul(16)
            .and_then(|v| v.checked_add(u128::from(digit)))
        else {
            // Above 128 bits, every representable f64 integer is a multiple of 2^32.
            return Some(0);
        };
        integer = next;
    }
    let low = (integer as f64).rem_euclid(4294967296.0) as u32;
    Some(if negative { low.wrapping_neg() } else { low })
}

/// JavaScript's ToUint32 (`n >>> 0`).
fn js_uint32(n: f64) -> u32 {
    if !n.is_finite() {
        return 0;
    }
    n.trunc().rem_euclid(4294967296.0) as u32
}

/// Generate content with async media/enrichment hooks and apply wrappers/context in the source's operation order.
pub async fn content(
    input: &Content,
    modifiers: &Modifiers,
    options: &ContentOptions,
    hooks: &dyn ContentHooks,
) -> Result<proto::Message, Error> {
    use proto::message as p;
    let mut m = proto::Message::default();
    // Track insertion order independently of protobuf field order (notably polls/events).
    let mut first = match input {
        Content::Text(text) => {
            let preview = match &text.link_preview {
                Preview::Provided(preview) => Some(preview.as_ref().clone()),
                Preview::Disabled => None,
                Preview::Automatic => {
                    if let Some(url) = extract_url(&text.text) {
                        match hooks.link_preview(url.into()).await {
                            Ok(preview) => preview,
                            Err(error) => {
                                tracing::warn!(?error, "url generation failed");
                                None
                            }
                        }
                    } else {
                        None
                    }
                }
            };
            let mut ext = p::ExtendedTextMessage {
                text: Some(text.text.clone()),
                ..Default::default()
            };
            if let Some(preview) = preview {
                ext.matched_text = preview.matched_text;
                ext.jpeg_thumbnail = preview.jpeg_thumbnail;
                ext.description = preview.description;
                ext.title = preview.title;
                ext.preview_type = Some(0);
                if let Some(image) = preview.high_quality_thumbnail {
                    ext.thumbnail_direct_path = image.direct_path;
                    ext.media_key = image.media_key;
                    ext.media_key_timestamp = image.media_key_timestamp;
                    ext.thumbnail_width = image.width;
                    ext.thumbnail_height = image.height;
                    ext.thumbnail_sha256 = image.file_sha256;
                    ext.thumbnail_enc_sha256 = image.file_enc_sha256;
                }
            }
            ext.background_argb = options.background_color.as_ref().and_then(color_argb);
            ext.font = options.font.filter(|v| *v != 0);
            m.extended_text_message = Some(Box::new(ext));
            Field::ExtendedTextMessage
        }
        Content::Contacts(contacts) => match contacts.contacts.len() {
            0 => return Err(Error::EmptyContacts),
            1 => {
                m.contact_message = Some(Box::new(contacts.contacts[0].clone()));
                Field::ContactMessage
            }
            _ => {
                m.contacts_array_message = Some(contacts.clone());
                Field::ContactsArrayMessage
            }
        },
        Content::Location(location) => {
            m.location_message = Some(location.clone());
            Field::LocationMessage
        }
        Content::Reaction(reaction) => {
            let mut reaction = reaction.clone();
            if reaction.sender_timestamp_ms.is_none_or(|v| v == 0) {
                reaction.sender_timestamp_ms = Some(hooks.now_ms()?);
            }
            m.reaction_message = Some(*reaction);
            Field::ReactionMessage
        }
        Content::Delete(key) => {
            m.protocol_message = Some(Box::new(p::ProtocolMessage {
                key: Some(key.clone()),
                r#type: Some(p::protocol_message::Type::Revoke as i32),
                ..Default::default()
            }));
            Field::ProtocolMessage
        }
        Content::Forward { message, force } => {
            m = forward(message, *force)?;
            Field::first(&m, false).ok_or(Error::InvalidContent)?
        }
        Content::Disappearing(value) => {
            m = disappearing_setting(Some(value.expiration()));
            Field::EphemeralMessage
        }
        Content::GroupInvite(invite) => {
            m.group_invite_message = Some(Box::new(p::GroupInviteMessage {
                invite_code: invite.invite_code.clone(),
                invite_expiration: invite.invite_expiration,
                caption: invite.caption.clone(),
                group_jid: invite.group_jid.clone(),
                group_name: invite.group_name.clone(),
                jpeg_thumbnail: hooks
                    .invite_thumbnail(invite.group_jid.clone().unwrap_or_default())
                    .await?,
                ..Default::default()
            }));
            Field::GroupInviteMessage
        }
        Content::Pin {
            key,
            kind,
            duration_seconds,
        } => {
            m.pin_in_chat_message = Some(p::PinInChatMessage {
                key: Some(key.clone()),
                r#type: Some(*kind),
                sender_timestamp_ms: Some(hooks.now_ms()?),
            });
            m.message_context_info = Some(proto::MessageContextInfo {
                message_add_on_duration_in_secs: Some(if *kind == 1 {
                    duration_seconds.filter(|v| *v != 0).unwrap_or(86400)
                } else {
                    0
                }),
                ..Default::default()
            });
            Field::PinInChatMessage
        }
        Content::Keep { key, undo } => {
            let key = &key.key;
            if key.id.as_deref().is_none_or(str::is_empty)
                || key.remote_jid.as_deref().is_none_or(str::is_empty)
            {
                return Err(Error::Rejected(
                    "keep and unkeep require the key of the message".into(),
                ));
            }
            m.keep_in_chat_message = Some(p::KeepInChatMessage {
                key: Some(messages::addon_send::wire_key(key)),
                keep_type: Some(if *undo {
                    proto::KeepType::UndoKeepForAll
                } else {
                    proto::KeepType::KeepForAll
                } as i32),
                timestamp_ms: Some(hooks.now_ms()?),
            });
            Field::KeepInChatMessage
        }
        // They need the secret of an earlier message, which only the socket finds.
        Content::AnswerPoll(_) | Content::AnswerEvent(_) => {
            return Err(Error::Rejected(
                "pollVote and eventResponse can only be sent through sendMessage".into(),
            ));
        }
        Content::AddPollOption(_) => {
            return Err(Error::Rejected(
                "addPollOption can only be sent through sendMessage".into(),
            ));
        }
        Content::TemplateButtonReply {
            id,
            display_text,
            index,
        } => {
            m.template_button_reply_message = Some(Box::new(p::TemplateButtonReplyMessage {
                selected_id: Some(id.clone()),
                selected_display_text: Some(display_text.clone()),
                selected_index: Some(*index),
                ..Default::default()
            }));
            Field::TemplateButtonReplyMessage
        }
        Content::ButtonReply { id, display_text } => {
            m.buttons_response_message = Some(Box::new(p::ButtonsResponseMessage {
                selected_button_id: Some(id.clone()),
                r#type: Some(p::buttons_response_message::Type::DisplayText as i32),
                response: Some(p::buttons_response_message::Response::SelectedDisplayText(
                    display_text.clone(),
                )),
                ..Default::default()
            }));
            Field::ButtonsResponseMessage
        }
        Content::ListReply(reply) => {
            m.list_response_message = Some(reply.clone());
            Field::ListResponseMessage
        }
        Content::Event(event) => {
            if event.reminder_offset_sec.is_some_and(|n| n < 0) {
                return Err(Error::Rejected(REMINDER_OFFSET.into()));
            }
            let join_link = if let Some(kind) = event.call {
                hooks.call_link(kind, event.start_time).await?.map(|token| {
                    format!(
                        "https://call.whatsapp.com/{}/{token}",
                        if kind == CallKind::Audio {
                            "voice"
                        } else {
                            "video"
                        }
                    )
                })
            } else {
                None
            };
            m.message_context_info = Some(proto::MessageContextInfo {
                message_secret: Some(match &event.message_secret {
                    Some(secret) => secret.clone(),
                    None => hooks.message_secret()?,
                }),
                ..Default::default()
            });
            m.event_message = Some(Box::new(p::EventMessage {
                name: Some(event.name.clone()),
                description: event.description.clone(),
                start_time: Some(event.start_time),
                end_time: event.end_time,
                location: event.location.clone(),
                join_link,
                is_canceled: Some(event.is_canceled.unwrap_or(false)),
                extra_guests_allowed: event.extra_guests_allowed,
                is_schedule_call: Some(event.is_schedule_call.unwrap_or(false)),
                has_reminder: event.reminder_offset_sec.map(|_| true),
                reminder_offset_sec: event.reminder_offset_sec,
                ..Default::default()
            }));
            Field::EventMessage
        }
        Content::Poll(poll) => {
            let count = poll.selectable_count.unwrap_or(0);
            if count < 0 || count as u64 > poll.values.len() as u64 || count > i64::from(u32::MAX) {
                return Err(Error::PollCount {
                    max: poll.values.len(),
                });
            }
            m.message_context_info = Some(proto::MessageContextInfo {
                message_secret: Some(match &poll.message_secret {
                    Some(secret) => secret.clone(),
                    None => hooks.message_secret()?,
                }),
                ..Default::default()
            });
            // Upstream 7.3.1 (da03989, 7e5cce6): an image poll needs one
            // 32-byte digest per option, and digests need an image poll.
            let image = poll.content_type == Some(p::PollContentType::Image);
            let hashes = poll.option_image_hashes.as_deref();
            if (image || hashes.is_some())
                && (!image
                    || hashes.map(<[_]>::len) != Some(poll.values.len())
                    || hashes.is_some_and(|h| h.iter().any(|h| h.len() != 32)))
            {
                return Err(Error::Rejected(POLL_IMAGE_HASHES.into()));
            }
            let creation = Box::new(p::PollCreationMessage {
                name: Some(poll.name.clone()),
                selectable_options_count: Some(count as u32),
                options: poll
                    .values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| p::poll_creation_message::Option {
                        option_name: Some(value.clone()),
                        option_hash: hashes
                            .and_then(|h| h.get(index))
                            .map(|digest| poll_option_hash(value, digest)),
                        ..Default::default()
                    })
                    .collect(),
                poll_content_type: poll.content_type.map(|t| t as i32),
                ..Default::default()
            });
            if poll.to_announcement_group {
                m.poll_creation_message_v2 = Some(creation);
            } else if count == 1 || image {
                m.poll_creation_message_v3 = Some(creation);
            } else {
                m.poll_creation_message = Some(creation);
            }
            Field::MessageContextInfo
        }
        Content::PollVote(vote) => {
            // The creator derives the key from the deviceless JIDs, so a device suffix makes the vote undecryptable.
            for (field, value) in [
                ("pollCreatorJid", &vote.poll_creator_jid),
                ("voterJid", &vote.voter_jid),
            ] {
                if value.is_empty() || crate::jid::normalized_user(value) != *value {
                    return Err(Error::PollVoteJid {
                        field,
                        value: value.clone(),
                    });
                }
                if !matches!(server(value), "lid" | "s.whatsapp.net") {
                    return Err(Error::PollVoteServer {
                        field,
                        value: value.clone(),
                    });
                }
            }
            // Both come from the chat's addressing mode; a mixed pair encrypts a vote the creator cannot decrypt.
            if server(&vote.poll_creator_jid) != server(&vote.voter_jid) {
                return Err(Error::PollVoteMixed {
                    creator: vote.poll_creator_jid.clone(),
                    voter: vote.voter_jid.clone(),
                });
            }
            let id = vote.poll_key.id.as_deref().unwrap_or_default();
            let encrypted = messages::encrypt_poll_vote(
                &p::PollVoteMessage {
                    selected_options: vote
                        .selected_options
                        .iter()
                        .map(|name| crypto::sha256(name.as_bytes()).to_vec())
                        .collect(),
                },
                &messages::PollContext {
                    poll_creator_jid: &vote.poll_creator_jid,
                    poll_msg_id: id,
                    poll_enc_key: &vote.message_secret,
                    voter_jid: &vote.voter_jid,
                },
            )?;
            m.poll_update_message = Some(p::PollUpdateMessage {
                poll_creation_message_key: Some(vote.poll_key.clone()),
                vote: Some(encrypted),
                // Empty, as in a phone's votes.
                metadata: Some(Default::default()),
                sender_timestamp_ms: Some(hooks.now_ms()?),
            });
            Field::PollUpdateMessage
        }
        Content::Album {
            expected_image_count,
            expected_video_count,
        } => {
            m.album_message = Some(Box::new(p::AlbumMessage {
                expected_image_count: *expected_image_count,
                expected_video_count: *expected_video_count,
                ..Default::default()
            }));
            Field::AlbumMessage
        }
        Content::SharePhoneNumber => {
            m.protocol_message = Some(Box::new(p::ProtocolMessage {
                r#type: Some(p::protocol_message::Type::SharePhoneNumber as i32),
                ..Default::default()
            }));
            Field::ProtocolMessage
        }
        Content::RequestPhoneNumber => {
            m.request_phone_number_message = Some(Box::default());
            Field::RequestPhoneNumberMessage
        }
        Content::RequestLocation => {
            m.request_location_message = Some(Box::default());
            Field::RequestLocationMessage
        }
        // Upstream master #3309 (9ca6daac): inside `limitSharingMessage`, as
        // WAWebGenerateProtocolLimitSharingMessageProto sends it.
        Content::LimitSharing(limited) => {
            let protocol = p::ProtocolMessage {
                r#type: Some(p::protocol_message::Type::LimitSharing as i32),
                limit_sharing: Some(proto::LimitSharing {
                    sharing_limited: Some(*limited),
                    trigger: Some(proto::limit_sharing::TriggerType::ChatSetting as i32),
                    limit_sharing_setting_timestamp: Some(hooks.now_ms()?),
                    initiated_by_me: Some(true),
                }),
                ..Default::default()
            };
            m.limit_sharing_message = Some(Box::new(p::FutureProofMessage {
                message: Some(Box::new(proto::Message {
                    protocol_message: Some(Box::new(protocol)),
                    ..Default::default()
                })),
            }));
            Field::LimitSharingMessage
        }
        Content::VideoNote { input, fields } => {
            // Upstream 7.1.1: a channel video note is uploaded as one (to its
            // own channel path); elsewhere it is uploaded as a video. Upstream
            // master #3396e: with the caller's fields, as an ordinary video.
            let channel = options.media.upload.newsletter;
            let request = crate::media::Request {
                input: input.clone(),
                payload: crate::media::Payload::Video(fields.clone()),
                video_note: channel,
            };
            let mut media_options = options.media.clone();
            media_options.view_once = modifiers.view_once;
            let prepared = hooks.prepare_media(&request, &media_options).await?;
            m.ptv_message = if channel {
                prepared.ptv_message
            } else {
                prepared.video_message
            };
            Field::PtvMessage
        }
        Content::Product { image, template } => {
            let request = crate::media::Request {
                input: image.clone(),
                payload: crate::media::Payload::Image(Box::default()),
                video_note: false,
            };
            let prepared = hooks.prepare_media(&request, &options.media).await?;
            let mut product = template.clone();
            product
                .product
                .get_or_insert_with(Box::default)
                .product_image = prepared.image_message;
            m.product_message = Some(product);
            Field::ProductMessage
        }
        Content::Media(request) => {
            let mut media_options = options.media.clone();
            media_options.background_color = options.background_color.clone();
            // Upstream #3327 passes the whole content, view-once flag
            // included, to the media preparation.
            media_options.view_once = modifiers.view_once;
            m = hooks.prepare_media(request, &media_options).await?;
            Field::first(&m, false).ok_or(Error::InvalidContent)?
        }
        Content::PreparedMedia(message) => {
            m = *message.clone();
            Field::first(&m, false).ok_or(Error::InvalidContent)?
        }
        Content::SoundSticker(sound_sticker) => {
            if !crate::media::can_carry_sticker_sound(options.media.destination.as_deref()) {
                return Err(Error::Rejected(
                    "Stickers with sound cannot be sent to channels, statuses or bots".into(),
                ));
            }
            let sound = hooks
                .read_sticker_sound(&sound_sticker.sound, &options.media)
                .await?;
            let sticker = crate::media::Request {
                input: sound_sticker.input.clone(),
                payload: crate::media::Payload::Sticker(sound_sticker.sticker.clone()),
                video_note: false,
            };
            let audio = crate::media::Request {
                input: crate::media::Input::bytes(sound.audio),
                payload: crate::media::Payload::Audio(Box::new(p::AudioMessage {
                    mimetype: Some(sound.mimetype.into()),
                    seconds: Some(sound.seconds),
                    ..Default::default()
                })),
                video_note: false,
            };
            let mut media_options = options.media.clone();
            media_options.background_color = options.background_color.clone();
            // Upstream passes the sticker's content, view-once flag included,
            // but not to the sound's audio.
            let sticker_options = crate::media::PrepareOptions {
                view_once: modifiers.view_once,
                ..media_options.clone()
            };
            let (prepared, audio) = futures_util::try_join!(
                hooks.prepare_media(&sticker, &sticker_options),
                hooks.prepare_media(&audio, &media_options)
            )?;
            m = prepared;
            m.sticker_message
                .as_mut()
                .ok_or(Error::InvalidContent)?
                .audio = audio
                .audio_message
                .map(p::sticker_message::Audio::AudioMessage);
            Field::StickerMessage
        }
        Content::StickerPack(pack) => {
            m.sticker_pack_message = Some(Box::new(
                hooks.prepare_sticker_pack(pack, &options.media).await?,
            ));
            Field::StickerPackMessage
        }
    };
    let context_member = matches!(
        input,
        Content::Contacts(_)
            | Content::Location(_)
            | Content::PreparedMedia(_)
            | Content::Media(_)
            | Content::SoundSticker(_)
            | Content::VideoNote { .. }
            | Content::Product { .. }
    ) || first.context(&m).is_some();
    if modifiers.view_once {
        m = proto::Message {
            view_once_message: Some(Box::new(p::FutureProofMessage {
                message: Some(Box::new(m)),
            })),
            ..Default::default()
        };
        first = Field::ViewOnceMessage;
    }
    if !modifiers.mentions.is_empty() || modifiers.mention_all {
        let existing = first.context(&m);
        let mut context = existing.cloned().unwrap_or_default();
        if !modifiers.mentions.is_empty() {
            context.mentioned_jid = modifiers.mentions.clone();
        }
        if modifiers.mention_all {
            context.non_jid_mentions = Some(1);
        } else if existing.is_none() && !context_member {
            context.non_jid_mentions = Some(0);
        }
        first.set_context(&mut m, Some(context));
    }
    if let Some(key) = &modifiers.edit {
        m = proto::Message {
            protocol_message: Some(Box::new(p::ProtocolMessage {
                key: Some(key.clone()),
                edited_message: Some(Box::new(m)),
                timestamp_ms: Some(hooks.now_ms()?),
                r#type: Some(p::protocol_message::Type::MessageEdit as i32),
                ..Default::default()
            })),
            ..Default::default()
        };
        first = Field::ProtocolMessage;
    }
    if let Some(patch) = &modifiers.context {
        let mut context = first.context(&m).cloned().unwrap_or_default();
        patch.apply(&mut context);
        first.set_context(&mut m, Some(context));
    }
    // Upstream 7.3.1 (#3105): only a forward gets here with a sound it may not
    // carry; WhatsApp Web forwards the sticker without it.
    let sound_sticker = matches!(input, Content::SoundSticker(_));
    if options.sound_sticker_forwards || sound_sticker {
        if !crate::media::can_carry_sticker_sound(options.media.destination.as_deref())
            && let Some(sticker) = m.sticker_message.as_mut()
        {
            sticker.audio = None;
        }
        crate::media::wrap_sound_sticker(&mut m);
    }
    if let Some(parent) = &modifiers.album_parent_key {
        m.message_context_info
            .get_or_insert_default()
            .message_association = Some(proto::MessageAssociation {
            association_type: Some(proto::message_association::AssociationType::MediaAlbum as i32),
            parent_message_key: Some(parent.clone()),
            ..Default::default()
        });
    }
    if reporting::should_include_token(&m) {
        let context = m.message_context_info.get_or_insert_default();
        if context.message_secret.is_none() {
            context.message_secret = Some(hooks.message_secret()?);
        }
    }
    Ok(m)
}

/// The `optionHash` of an image poll option, as upstream 7.3.1 writes it:
/// `sha256hex(sha256hex(name) + base64(digest))`, which WhatsApp matches
/// against the option image's `fileSha256`.
pub fn poll_option_hash(name: &str, image_digest: &[u8]) -> String {
    use base64::Engine as _;
    let name_hash = hex_lower(&crate::crypto::sha256(name.as_bytes()));
    let joined = name_hash + &base64::engine::general_purpose::STANDARD.encode(image_digest);
    hex_lower(&crate::crypto::sha256(joined.as_bytes()))
}
fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Generate content and its outgoing envelope, ready for relay.
pub async fn generate(
    recipient: &str,
    input: &Content,
    modifiers: &Modifiers,
    content_options: &ContentOptions,
    options: &Options,
    hooks: &dyn ContentHooks,
) -> Result<proto::WebMessageInfo, Error> {
    from_content(
        recipient,
        content(input, modifiers, content_options, hooks).await?,
        options,
    )
}
