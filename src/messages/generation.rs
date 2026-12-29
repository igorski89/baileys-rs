//! Message construction from protobuf content, forwarding and content extraction.
use crate::{jid, messages, proto, relay};
use std::time::{SystemTime, UNIX_EPOCH};
mod content;
mod json;
pub use content::*;
pub use json::{content_from_json, content_server_id};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Media(#[from] crate::media::Error),
    #[error("no content in message")]
    MissingContent,
    #[error("message content cannot carry quote or expiration metadata")]
    InvalidContent,
    #[error("require atleast 1 contact")]
    EmptyContacts,
    #[error("poll.selectableCount in poll should be >= 0 and <= {max}")]
    PollCount { max: usize },
    #[error("pollVote.{field} must be a JID without device, got {value}")]
    PollVoteJid { field: &'static str, value: String },
    #[error("pollVote.{field} must be a LID or phone-number JID, got {value}")]
    PollVoteServer { field: &'static str, value: String },
    #[error(
        "pollVote.pollCreatorJid and pollVote.voterJid must use the same addressing mode, got {creator} and {voter}"
    )]
    PollVoteMixed { creator: String, voter: String },
    #[error("message generation hook failed: {0}")]
    Hook(String),
    #[error(transparent)]
    Message(#[from] messages::Error),
    #[error("Invalid media type")]
    InvalidMediaType,
    #[error("invalid message content: {0}")]
    Json(String),
    /// Content upstream refuses with a 400, with upstream's text.
    #[error("{0}")]
    Rejected(String),
    #[error(transparent)]
    Addon(#[from] messages::addon_send::Error),
}
impl Error {
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Media(error) => error.status_code(),
            Self::MissingContent
            | Self::InvalidContent
            | Self::EmptyContacts
            | Self::PollCount { .. }
            | Self::PollVoteJid { .. }
            | Self::PollVoteServer { .. }
            | Self::PollVoteMixed { .. }
            | Self::InvalidMediaType
            | Self::Json(_)
            | Self::Rejected(_) => Some(400),
            Self::Addon(error) => error.status_code(),
            Self::Hook(_) => None,
            Self::Message(_) => None,
        }
    }
}

macro_rules! message_fields {
    ($($variant:ident, $field:ident, $name:literal, $content:literal;)*) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Field { $($variant,)* }
        impl Field {
            fn first(message: &proto::Message, content_only: bool) -> Option<Self> {
                $(if (!content_only || $content) && message.$field.is_some() {
                    return Some(Self::$variant);
                })*
                None
            }
            fn name(self) -> &'static str {
                match self { $(Self::$variant => $name,)* }
            }
            fn set_fields(message: &proto::Message) -> Vec<Self> {
                let mut fields = vec![];
                $(if message.$field.is_some() {
                    fields.push(Self::$variant);
                })*
                fields
            }
            fn set_names(message: &proto::Message) -> Vec<&'static str> {
                let mut names = vec![];
                $(if message.$field.is_some() {
                    names.push($name);
                })*
                names
            }
            fn isolate(self, message: &proto::Message) -> proto::Message {
                let mut result = proto::Message::default();
                match self { $(Self::$variant => result.$field = message.$field.clone(),)* }
                result
            }
        }
    };
}
macro_rules! context_fields {
    ($($variant:ident, $field:ident;)*) => {
        impl Field {
            fn context(self, message: &proto::Message) -> Option<&proto::ContextInfo> {
                match self {
                    $(Self::$variant => message.$field.as_ref()?.context_info.as_deref(),)*
                    _ => None,
                }
            }
            fn set_context(self, message: &mut proto::Message, context: Option<proto::ContextInfo>) {
                match self {
                    $(Self::$variant => {
                        if let Some(payload) = message.$field.as_mut() {
                            payload.context_info = context.map(Box::new);
                        }
                    },)*
                    // Upstream's runtime-only contextInfo is discarded by protobuf encoding.
                    _ => {},
                }
            }
        }
    };
}
include!("generation_fields.rs");

/// Select the first content field in protobuf schema order, excluding sender-key distribution.
pub fn content_type(message: Option<&proto::Message>) -> Option<&'static str> {
    // A poll option's image names its wrapper, as upstream 7.3.1 (7e5cce6:
    // "callers can index the message with it"); `relay::normalize` first
    // reaches the image.
    Field::first(message?, true).map(Field::name)
}

/// The `contextInfo` of the message's content field, as upstream's
/// `content[getContentType(content)].contextInfo`.
pub(crate) fn content_context_info(
    message: Option<&proto::Message>,
) -> Option<&proto::ContextInfo> {
    let message = message?;
    // A poll option's image names its inner type, which the outer message lacks.
    if message.poll_creation_option_image_message.is_some() {
        return None;
    }
    Field::first(message, true)?.context(message)
}

/// The file extension upstream derives for a media message: the MIME subtype, or `.jpeg`
/// (with the dot, as upstream has it) for location and product thumbnails.
pub fn media_extension(message: &proto::Message) -> Option<String> {
    let mimetype = match Field::first(message, false)?.name() {
        "locationMessage" | "liveLocationMessage" | "productMessage" => {
            return Some(".jpeg".into());
        }
        "imageMessage" => message.image_message.as_ref()?.mimetype.as_deref(),
        "videoMessage" => message.video_message.as_ref()?.mimetype.as_deref(),
        "ptvMessage" => message.ptv_message.as_ref()?.mimetype.as_deref(),
        "audioMessage" => message.audio_message.as_ref()?.mimetype.as_deref(),
        "documentMessage" => message.document_message.as_ref()?.mimetype.as_deref(),
        "stickerMessage" => message.sticker_message.as_ref()?.mimetype.as_deref(),
        _ => None,
    }?;
    let kind = mimetype.split(';').next()?;
    kind.split('/').nth(1).map(str::to_owned)
}
pub fn disappearing_setting(expiration: Option<u32>) -> proto::Message {
    proto::Message {
        ephemeral_message: Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(proto::message::protocol_message::Type::EphemeralSetting as i32),
                    ephemeral_expiration: Some(expiration.unwrap_or(0)),
                    ..Default::default()
                })),
                ..Default::default()
            })),
        })),
        ..Default::default()
    }
}

/// Normalize wrappers and replace context with only the upstream forwarding metadata.
pub fn forward(message: &proto::WebMessageInfo, force: bool) -> Result<proto::Message, Error> {
    let original = message.message.as_ref().ok_or(Error::MissingContent)?;
    let normalized = relay::normalize(Some(original)).ok_or(Error::InvalidContent)?;
    // Upstream master #3311 (ecd76b92): the content field alone; the
    // sender-key distributions and `messageContextInfo` of the stored message
    // stay behind. Of the rest, the first field is taken, as 7.3.1's
    // `Object.keys(content)[0]` did (master's `getContentType` also refuses
    // a message whose only field isn't named like a message, such as `call`).
    let mut field = Field::set_fields(normalized)
        .into_iter()
        .find(|f| {
            !matches!(
                f,
                Field::SenderKeyDistributionMessage
                    | Field::FastRatchetKeySenderKeyDistributionMessage
                    | Field::MessageContextInfo
            )
        })
        // Only envelope fields: 7.3.1's choice, the first of them.
        .or_else(|| Field::first(normalized, false))
        .ok_or(Error::InvalidContent)?;
    let mut content = field.isolate(normalized);
    let score = u64::from(
        field
            .context(&content)
            .and_then(|c| c.forwarding_score)
            .unwrap_or(0),
    ) + u64::from(force || message.key.as_ref().and_then(|k| k.from_me) != Some(true));
    if field == Field::Conversation {
        content.extended_text_message = Some(Box::new(proto::message::ExtendedTextMessage {
            text: content.conversation.take(),
            ..Default::default()
        }));
        field = Field::ExtendedTextMessage;
    }
    field.set_context(
        &mut content,
        Some(if score > 0 {
            proto::ContextInfo {
                forwarding_score: Some(score as u32),
                is_forwarded: Some(true),
                ..Default::default()
            }
        } else {
            proto::ContextInfo::default()
        }),
    );
    Ok(content)
}

#[derive(Debug, Default, Clone)]
pub struct Options {
    pub user_jid: String,
    pub message_id: Option<String>,
    pub timestamp_seconds: Option<u64>,
    pub quoted: Option<proto::WebMessageInfo>,
    /// The quoted key's `remoteJidAlt`: the other ID (LID or number) of its chat.
    pub quoted_remote_jid_alt: Option<String>,
    pub ephemeral_expiration: Option<u32>,
    /// Quote as upstream 7.2.3 (#3144): a channel post keeps a quote of the
    /// same channel, with the channel as its participant; a quote of a
    /// channel post elsewhere names the channel; and plain text with a quote
    /// goes as extended text. Without it a channel post drops every quote
    /// and plain text with a quote is an error, as in 7.0.2. Set by the
    /// socket with `socket::Config::channel_posts`.
    pub channel_quotes: bool,
    /// Send to a group as a group status (upstream 7.3.1's `groupStatus`,
    /// #3032): a post is wrapped in `groupStatusMessageV2`; an add-on
    /// (reaction, delete, ...) stays as it is. Only for a group.
    pub group_status: bool,
    /// Quote a sticker with sound without its sound, as upstream 7.3.1 and
    /// WhatsApp Web do (#3105, WAWebStickersGenerateStickerMessageProto).
    /// Without it the quote carries the sticker's `audioMessage`, as before.
    /// Set by the socket with `socket::Config::sound_sticker_forwards`.
    pub sound_sticker_quotes: bool,
}

pub(crate) fn normalize_mut(mut message: &mut proto::Message) -> Option<&mut proto::Message> {
    for _ in 0..5 {
        if message.ephemeral_message.is_none()
            && message.view_once_message.is_none()
            && message.document_with_caption_message.is_none()
            && message.view_once_message_v2.is_none()
            && message.view_once_message_v2_extension.is_none()
            && message.edited_message.is_none()
            && message.associated_child_message.is_none()
            && message.poll_creation_option_image_message.is_none()
            && message.group_status_message.is_none()
            && message.group_status_message_v2.is_none()
            && message.audio_sticker_message.is_none()
        {
            break;
        }
        let wrapper = message
            .ephemeral_message
            .as_deref_mut()
            .or(message.view_once_message.as_deref_mut())
            .or(message.document_with_caption_message.as_deref_mut())
            .or(message.view_once_message_v2.as_deref_mut())
            .or(message.view_once_message_v2_extension.as_deref_mut())
            .or(message.edited_message.as_deref_mut())
            .or(message.associated_child_message.as_deref_mut())
            .or(message.poll_creation_option_image_message.as_deref_mut())
            .or(message.group_status_message.as_deref_mut())
            .or(message.group_status_message_v2.as_deref_mut())
            .or(message.audio_sticker_message.as_deref_mut())?;
        message = wrapper.message.as_deref_mut()?;
    }
    Some(message)
}

/// Build an outgoing message, applying quote/expiration context to the normalized payload.
pub fn from_content(
    recipient: &str,
    mut message: proto::Message,
    options: &Options,
) -> Result<proto::WebMessageInfo, Error> {
    let newsletter = recipient.ends_with("@newsletter");
    let quoted_chat = options
        .quoted
        .as_ref()
        .and_then(|q| q.key.as_ref())
        .and_then(|k| k.remote_jid.as_deref())
        .filter(|chat| !chat.is_empty());
    // WhatsApp Web only lets a channel post quote the same channel.
    let can_quote = !newsletter
        || (options.channel_quotes
            && quoted_chat
                .is_none_or(|chat| jid::normalized_user(chat) == jid::normalized_user(recipient)));
    let quoted = options.quoted.as_ref().filter(|_| can_quote);
    let expiration = options
        .ephemeral_expiration
        .filter(|v| *v != 0 && !newsletter);
    if quoted.is_some() || expiration.is_some() {
        let inner = normalize_mut(&mut message).ok_or(Error::InvalidContent)?;
        // Plain text has nowhere to carry the quote, so it goes as extended
        // text (upstream 7.2.3, #3144); before, this was an error.
        if options.channel_quotes
            && quoted.is_some()
            && let Some(text) = inner.conversation.take()
        {
            inner.extended_text_message = Some(Box::new(proto::message::ExtendedTextMessage {
                text: Some(text),
                ..Default::default()
            }));
        }
        let field = Field::first(inner, true).ok_or(Error::InvalidContent)?;
        if field == Field::Conversation {
            return Err(Error::InvalidContent);
        }
        let mut context = field.context(inner).cloned().unwrap_or_default();
        if let Some(quoted) = quoted {
            let key = quoted.key.as_ref().ok_or(Error::InvalidContent)?;
            // WhatsApp Web names the channel for a quote in or of a channel.
            let participant = if newsletter {
                Some(recipient)
            } else if options.channel_quotes
                && quoted_chat.is_some_and(|chat| chat.ends_with("@newsletter"))
            {
                quoted_chat
            } else if key.from_me == Some(true) {
                Some(options.user_jid.as_str())
            } else {
                quoted
                    .participant
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or(key.participant.as_deref().filter(|s| !s.is_empty()))
                    .or(key.remote_jid.as_deref())
            };
            let quoted_inner =
                relay::normalize(quoted.message.as_ref()).ok_or(Error::InvalidContent)?;
            let quoted_message = if let Some(quoted_field) = Field::first(quoted_inner, true) {
                let mut content = quoted_field.isolate(quoted_inner);
                quoted_field.set_context(&mut content, None);
                if options.sound_sticker_quotes
                    && let Some(sticker) = content.sticker_message.as_mut()
                {
                    sticker.audio = None;
                }
                content
            } else {
                proto::Message::default()
            };
            context.participant = Some(jid::normalized_user(participant.unwrap_or("")));
            context.stanza_id = key.id.clone();
            context.quoted_message = Some(Box::new(quoted_message));
            // As WhatsApp Web (upstream 7.2.1, #3091): only a quote from another
            // chat names it. A device suffix or the chat's other ID is not
            // another chat, and phones drop the quote when it is set.
            let chat = jid::normalized_user(recipient);
            let same_chat = [
                key.remote_jid.as_deref(),
                options.quoted_remote_jid_alt.as_deref(),
            ]
            .into_iter()
            .flatten()
            .any(|jid| !jid.is_empty() && jid::normalized_user(jid) == chat);
            if !same_chat && key.remote_jid.as_ref().is_some_and(|jid| !jid.is_empty()) {
                context.remote_jid = key.remote_jid.clone();
            }
            field.set_context(inner, Some(context.clone()));
        }
        if let Some(expiration) = expiration
            && field != Field::ProtocolMessage
            && field != Field::EphemeralMessage
        {
            context.expiration = Some(expiration);
            field.set_context(inner, Some(context));
        }
    }
    if options.group_status {
        if !recipient.ends_with("@g.us") {
            return Err(Error::Rejected(
                "Group statuses can only be sent to a group".into(),
            ));
        }
        message = messages::status::wrap_group_status_message(message);
    }
    let id = match options.message_id.as_ref().filter(|id| !id.is_empty()) {
        Some(id) => id.clone(),
        None => messages::generate_id_v2(None)?,
    };
    Ok(proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some(recipient.into()),
            from_me: Some(true),
            id: Some(id),
            ..Default::default()
        }),
        message: Some(message),
        message_timestamp: Some(options.timestamp_seconds.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        })),
        participant: (recipient.ends_with("@g.us") || recipient == jid::STORIES_JID)
            .then(|| options.user_jid.clone()),
        status: Some(proto::web_message_info::Status::Pending as i32),
        ..Default::default()
    })
}

/// Extract media or text from buttons/templates after normalizing future-proof wrappers.
pub fn extract(message: Option<&proto::Message>) -> Option<proto::Message> {
    let content = relay::normalize(message)?;
    macro_rules! media {
        ($header:expr, $ty:path, $fallback:expr) => {{
            use $ty as Header;
            match $header {
                Some(Header::ImageMessage(value)) => proto::Message {
                    image_message: Some(value.clone()),
                    ..Default::default()
                },
                Some(Header::DocumentMessage(value)) => proto::Message {
                    document_message: Some(value.clone()),
                    ..Default::default()
                },
                Some(Header::VideoMessage(value)) => proto::Message {
                    video_message: Some(value.clone()),
                    ..Default::default()
                },
                Some(Header::LocationMessage(value)) => proto::Message {
                    location_message: Some(value.clone()),
                    ..Default::default()
                },
                _ => proto::Message {
                    conversation: $fallback,
                    ..Default::default()
                },
            }
        }};
    }
    if let Some(buttons) = &content.buttons_message {
        return Some(media!(
            buttons.header.as_ref(),
            proto::message::buttons_message::Header,
            buttons.content_text.clone()
        ));
    }
    if let Some(template) = &content.template_message {
        use proto::message::template_message::Format;
        let hydrated = match &template.format {
            Some(Format::HydratedFourRowTemplate(value)) => Some(value.as_ref()),
            _ => template.hydrated_template.as_deref(),
        };
        if let Some(hydrated) = hydrated {
            return Some(media!(
                hydrated.title.as_ref(),
                proto::message::template_message::hydrated_four_row_template::Title,
                hydrated.hydrated_content_text.clone()
            ));
        }
        if let Some(Format::FourRowTemplate(value)) = &template.format {
            return Some(media!(
                value.title.as_ref(),
                proto::message::template_message::four_row_template::Title,
                Some(String::new())
            ));
        }
    }
    // As upstream 7.2.4: reply buttons and native flow carry their media in the
    // interactive header.
    use proto::message::interactive_message::header::Media;
    let header = content
        .interactive_message
        .as_ref()
        .and_then(|i| i.header.as_ref())
        .and_then(|h| h.media.as_ref());
    match header {
        Some(Media::ImageMessage(value)) => {
            return Some(proto::Message {
                image_message: Some(value.clone()),
                ..Default::default()
            });
        }
        Some(Media::VideoMessage(value)) => {
            return Some(proto::Message {
                video_message: Some(value.clone()),
                ..Default::default()
            });
        }
        Some(Media::DocumentMessage(value)) => {
            return Some(proto::Message {
                document_message: Some(value.clone()),
                ..Default::default()
            });
        }
        _ => {}
    }
    Some(content.clone())
}

/// Whether upstream marks a message generated with `groupStatus` as a group
/// status post (`WAMessage.isGroupStatus`): a post, or one already wrapped,
/// and not an add-on.
pub fn is_group_status_post(message: &proto::WebMessageInfo, group_status: bool) -> bool {
    group_status && messages::status::has_group_status_wrapper(message.message.as_ref())
}

/// Upstream's `markGroupStatusContent`: `contextInfo.isGroupStatus` on the
/// message's first content, looking through future-proof wrappers. Content
/// without a `contextInfo` is left as it is, as protobuf encoding drops the
/// field upstream. Fields are taken in schema order, where upstream takes
/// the object's key order; they differ only for a message with several
/// contents.
pub(crate) fn mark_group_status(message: &mut proto::Message) {
    let Some(field) = Field::first(message, false) else {
        return;
    };
    let wrapper = match field {
        Field::EphemeralMessage => message.ephemeral_message.as_deref_mut(),
        Field::ViewOnceMessage => message.view_once_message.as_deref_mut(),
        Field::ViewOnceMessageV2 => message.view_once_message_v2.as_deref_mut(),
        Field::ViewOnceMessageV2Extension => message.view_once_message_v2_extension.as_deref_mut(),
        Field::DocumentWithCaptionMessage => message.document_with_caption_message.as_deref_mut(),
        _ => {
            let mut context = field.context(message).cloned().unwrap_or_default();
            context.is_group_status = Some(true);
            field.set_context(message, Some(context));
            return;
        }
    };
    if let Some(inner) = wrapper.and_then(|w| w.message.as_deref_mut()) {
        mark_group_status(inner);
    }
}

/// The names of the fields set on a message, in schema order (upstream's
/// `Object.keys` of a decoded message, without the unset ones).
pub fn set_fields(message: &proto::Message) -> Vec<&'static str> {
    Field::set_names(message)
}
