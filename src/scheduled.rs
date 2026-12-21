//! Scheduled messages, receive side (upstream 7.2.4, #3163; `Utils/scheduled-messages.ts`).
//!
//! WhatsApp delivers a scheduled message early as a `conditionalRevealMessage`, encrypted
//! with a 32-byte reveal key that arrives at the scheduled time in a MEX notification. The
//! message is kept in a cache until then (or decrypted at once when the key came first).
use crate::{binary::BinaryNode, binary::NodeContent, proto};
use prost::Message as _;

/// WAWebScheduledMsgConstants.SCHEDULED_MSG_REVEAL_KEY_BYTES
const REVEAL_KEY_BYTES: usize = 32;
/// WAWebScheduledMsgConstants.SCHEDULED_MSG_REVEAL_KEY_IV_BYTES
const REVEAL_IV_BYTES: usize = 12;
/// How long waiting messages and early keys are kept (30 days, as WhatsApp Web).
pub const RETENTION: std::time::Duration = std::time::Duration::from_secs(30 * 24 * 60 * 60);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("conditional reveal message is missing encIv or encPayload")]
    Missing,
    #[error("invalid reveal key length {0}")]
    KeyLength(usize),
    #[error("invalid conditional reveal IV length {0}")]
    IvLength(usize),
    #[error("scheduled message could not be decrypted")]
    Decrypt,
    #[error("scheduled message is not a valid message")]
    Decode,
}

/// A 32-byte reveal key; never printed.
#[derive(Clone, PartialEq, Eq)]
pub struct RevealKey(pub [u8; REVEAL_KEY_BYTES]);
impl std::fmt::Debug for RevealKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RevealKey(<redacted>)")
    }
}

/// `<meta type="scheduled_message">` on a message stanza.
#[derive(Clone, PartialEq, Eq)]
pub struct Meta {
    /// When the message goes out, in unix seconds; 0 when missing or invalid.
    pub scheduled_timestamp: u64,
    pub reveal_key_id: String,
    /// The reveal key; only sent for messages you scheduled from your phone.
    pub reveal_key: Option<[u8; REVEAL_KEY_BYTES]>,
}
impl std::fmt::Debug for Meta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Meta")
            .field("scheduled_timestamp", &self.scheduled_timestamp)
            .field("reveal_key_id", &self.reveal_key_id)
            .field("reveal_key", &self.reveal_key.map(|_| "<redacted>"))
            .finish()
    }
}

/// Reads `<meta type="scheduled_message" st><key rkid>32 bytes</key></meta>`, as upstream's
/// `parseScheduledMessageMeta`: only the first `scheduled_message` meta counts, and its key
/// must be exactly 32 raw bytes.
pub fn parse_meta(stanza: &BinaryNode) -> Option<Meta> {
    let meta = stanza.children("meta").find(|m| {
        m.attrs
            .get("type")
            .is_some_and(|t| t == "scheduled_message")
    })?;
    let key = meta.child("key")?;
    let reveal_key_id = key.attrs.get("rkid").filter(|id| !id.is_empty())?;
    // Number(st), then Number.isSafeInteger(st) && st > 0.
    let st = meta
        .attrs
        .get("st")
        .map_or(f64::NAN, |st| crate::privacy::number(st));
    let scheduled_timestamp = if st.fract() == 0.0 && st > 0.0 && st <= 9_007_199_254_740_991.0 {
        st as u64
    } else {
        0
    };
    let reveal_key = match &key.content {
        Some(NodeContent::Bytes(bytes)) => bytes.as_slice().try_into().ok(),
        _ => None,
    };
    Some(Meta {
        scheduled_timestamp,
        reveal_key_id: reveal_key_id.clone(),
        reveal_key,
    })
}

/// Decodes the `rk` of a reveal notification: URL-safe base64 (padding optional) of 32 bytes.
pub fn decode_reveal_key(rk: &str) -> Option<[u8; REVEAL_KEY_BYTES]> {
    if rk.is_empty() {
        return None;
    }
    // Buffer.from(rk with - and _ replaced, 'base64'), which also takes URL-safe input.
    crate::media::decode_base64(&rk.replace('-', "+").replace('_', "/"))
        .ok()?
        .try_into()
        .ok()
}

/// Decrypts a `conditionalRevealMessage` with its reveal key, as upstream's
/// `decryptConditionalRevealMessage`: AES-256-GCM without additional data; an
/// `associatedChildMessage` is unwrapped, taking the decrypted message's
/// `messageContextInfo`; the outer `messageSecret` fills a missing one.
pub fn decrypt(
    enc_iv: Option<&[u8]>,
    enc_payload: Option<&[u8]>,
    reveal_key: &[u8],
    outer_message_secret: Option<&[u8]>,
) -> Result<proto::Message, Error> {
    decrypt_filled(enc_iv, enc_payload, reveal_key, outer_message_secret).map(|(m, _)| m)
}

/// [`decrypt`], also telling whether the outer `messageSecret` filled a
/// missing one. Upstream then rebuilds `messageContextInfo` as a plain object
/// holding a `Buffer`, so its JSON differs from a decoded message's.
pub fn decrypt_filled(
    enc_iv: Option<&[u8]>,
    enc_payload: Option<&[u8]>,
    reveal_key: &[u8],
    outer_message_secret: Option<&[u8]>,
) -> Result<(proto::Message, bool), Error> {
    let (Some(iv), Some(payload)) = (enc_iv, enc_payload) else {
        return Err(Error::Missing);
    };
    if reveal_key.len() != REVEAL_KEY_BYTES {
        return Err(Error::KeyLength(reveal_key.len()));
    }
    if iv.len() != REVEAL_IV_BYTES {
        return Err(Error::IvLength(iv.len()));
    }
    let plaintext = zeroize::Zeroizing::new(
        crate::crypto::aes_decrypt_gcm(payload, reveal_key, iv, &[]).map_err(|_| Error::Decrypt)?,
    );
    let mut inner = proto::Message::decode(plaintext.as_slice()).map_err(|_| Error::Decode)?;
    if let Some(child) = inner
        .associated_child_message
        .as_mut()
        .and_then(|c| c.message.take())
    {
        let context = inner.message_context_info.take();
        inner = *child;
        inner.message_context_info = context;
    }
    if let Some(secret) = outer_message_secret.filter(|s| !s.is_empty())
        && inner
            .message_context_info
            .as_ref()
            .and_then(|c| c.message_secret.as_ref())
            .is_none_or(|s| s.is_empty())
    {
        inner
            .message_context_info
            .get_or_insert_with(Default::default)
            .message_secret = Some(secret.to_vec());
        return Ok((inner, true));
    }
    Ok((inner, false))
}

/// Why [`reveal`] failed.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RevealError {
    #[error("message is not a scheduled message placeholder")]
    NotScheduled,
    #[error(transparent)]
    Decrypt(#[from] Error),
}

/// A revealed scheduled message.
#[derive(Debug, Clone, PartialEq)]
pub struct Revealed {
    /// The placeholder's key, push name and verified name, the decrypted
    /// message and the scheduled time.
    pub message: proto::WebMessageInfo,
    /// The placeholder's `messageSecret` filled a missing one (upstream then
    /// writes `messageContextInfo` as a plain object; see
    /// `messages::EnvelopeMetadata::plain_context_info`).
    pub plain_context_info: bool,
}

/// Reveals a scheduled message from its placeholder (the
/// `conditionalRevealMessage` as received) and its reveal key, as upstream's
/// `revealScheduledMessage` builds it: the placeholder's key, push name and
/// verified business name, the decrypted message, and `timestamp` (unix
/// seconds; the current time when 0). The key is not cleaned again.
pub fn reveal(
    placeholder: &proto::WebMessageInfo,
    reveal_key: &[u8],
    timestamp: u64,
) -> Result<Revealed, RevealError> {
    let content = placeholder
        .message
        .as_ref()
        .ok_or(RevealError::NotScheduled)?;
    let conditional = content
        .conditional_reveal_message
        .as_ref()
        .ok_or(RevealError::NotScheduled)?;
    let outer_secret = content
        .message_context_info
        .as_ref()
        .and_then(|c| c.message_secret.as_deref())
        .filter(|s| !s.is_empty());
    let (message, plain_context_info) = decrypt_filled(
        conditional.enc_iv.as_deref(),
        conditional.enc_payload.as_deref(),
        reveal_key,
        outer_secret,
    )?;
    let timestamp = if timestamp > 0 {
        timestamp
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    };
    Ok(Revealed {
        message: proto::WebMessageInfo {
            key: placeholder.key.clone(),
            message: Some(message),
            message_timestamp: Some(timestamp),
            push_name: placeholder.push_name.clone().filter(|s| !s.is_empty()),
            verified_biz_name: placeholder
                .verified_biz_name
                .clone()
                .filter(|s| !s.is_empty()),
            ..Default::default()
        },
        plain_context_info,
    })
}

/// What a caller needs to reveal a scheduled message itself when this
/// socket can't (it restarted while the message was waiting). Not upstream:
/// see `Event::ScheduledMessage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// A reveal key: a contact's at the scheduled time when no waiting
    /// message was found, or your own (`own`) when you schedule from your
    /// phone, before its time. `timestamp` is the scheduled time (unix
    /// seconds; 0 when unknown).
    Key {
        chat: Option<String>,
        reveal_key_id: String,
        reveal_key: RevealKey,
        timestamp: u64,
        own: bool,
    },
    /// Your own scheduled message was posted (`SUCCESS`) or failed, and no
    /// waiting message was found.
    Posted {
        reveal_key_id: String,
        status: String,
    },
}

/// A scheduled message whose reveal key hasn't arrived, as upstream's `PendingScheduledMessage`.
#[derive(Clone, PartialEq)]
pub struct Pending {
    pub key: proto::MessageKey,
    /// Key fields that live beside the key here (alternate addresses, usernames).
    pub key_metadata: crate::messages::KeyMetadata,
    pub push_name: Option<String>,
    pub verified_biz_name: Option<String>,
    pub enc_iv: Vec<u8>,
    pub enc_payload: Vec<u8>,
    pub outer_message_secret: Option<Vec<u8>>,
    /// Only for messages you scheduled from your phone.
    pub reveal_key: Option<Vec<u8>>,
    pub scheduled_timestamp: u64,
}
impl std::fmt::Debug for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending")
            .field("key", &self.key)
            .field("scheduled_timestamp", &self.scheduled_timestamp)
            .finish_non_exhaustive()
    }
}

/// What `scheduled_message_cache` holds, under upstream's key strings.
#[derive(Clone, PartialEq)]
pub enum Entry {
    /// `pending:<rkid>`
    Pending(Box<Pending>),
    /// `orphan:<rkid>`: a reveal key that came before its message.
    Orphan(Vec<u8>),
    /// `cancelled:<rkid>`: unscheduled while its reveal may be on the way.
    Cancelled,
    /// `sent:<chat>:<id>`: the reveal key ID of a scheduled message this
    /// socket sent (upstream 7.2.4, #3165).
    Sent(String),
}
impl std::fmt::Debug for Entry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending(p) => f.debug_tuple("Pending").field(p).finish(),
            Self::Orphan(_) => f.write_str("Orphan(<redacted>)"),
            Self::Cancelled => f.write_str("Cancelled"),
            Self::Sent(id) => f.debug_tuple("Sent").field(id).finish(),
        }
    }
}
pub fn pending_key(reveal_key_id: &str) -> String {
    format!("pending:{reveal_key_id}")
}
pub fn orphan_key(reveal_key_id: &str) -> String {
    format!("orphan:{reveal_key_id}")
}
pub fn cancelled_key(reveal_key_id: &str) -> String {
    format!("cancelled:{reveal_key_id}")
}

// Send side (upstream 7.2.4, #3165, 2b634a3c).

/// `sent:<chat>:<id>`: the reveal key ID of a scheduled message this socket sent.
pub fn sent_key(chat: &str, message_id: &str) -> String {
    format!("sent:{}:{message_id}", crate::jid::normalized_user(chat))
}

/// WhatsApp Web's NACK code when a chat already has as many scheduled messages
/// as the server allows.
pub const LIMIT_NACK_CODE: u16 = 419;

/// Why a message can't be scheduled, or `None` when it can (upstream's
/// `getUnschedulableReason`): WhatsApp Web schedules text and a single image or
/// video that is not view once.
pub fn unschedulable_reason(message: Option<&proto::Message>) -> Option<&'static str> {
    let Some(message) = message else {
        return Some("the message is empty");
    };
    if message.view_once_message.is_some()
        || message.view_once_message_v2.is_some()
        || message.view_once_message_v2_extension.is_some()
    {
        return Some("view once media cannot be scheduled");
    }
    let Some(content) = crate::relay::normalize(Some(message)) else {
        return Some("the message is empty");
    };
    if content.image_message.as_ref().and_then(|m| m.view_once) == Some(true)
        || content.video_message.as_ref().and_then(|m| m.view_once) == Some(true)
    {
        return Some("view once media cannot be scheduled");
    }
    let kinds: Vec<_> = crate::messages::generation::set_fields(content)
        .into_iter()
        .filter(|name| *name != "messageContextInfo")
        .collect();
    let [kind] = kinds.as_slice() else {
        return Some("only text, one image or one video can be scheduled");
    };
    let text = |t: Option<&str>| {
        if t.is_some_and(|t| !t.trim().is_empty()) {
            None
        } else {
            Some("scheduled text cannot be empty")
        }
    };
    match *kind {
        "conversation" => text(content.conversation.as_deref()),
        "extendedTextMessage" => text(
            content
                .extended_text_message
                .as_ref()
                .and_then(|m| m.text.as_deref()),
        ),
        "imageMessage" | "videoMessage" => None,
        _ => Some("only text, one image or one video can be scheduled"),
    }
}

/// A message wrapped for scheduling (upstream's `encryptScheduledMessage`).
#[derive(Clone)]
pub struct Encrypted {
    pub reveal_key: [u8; REVEAL_KEY_BYTES],
    pub reveal_key_id: String,
    pub enc_iv: [u8; REVEAL_IV_BYTES],
    pub enc_payload: Vec<u8>,
    pub message_secret: Vec<u8>,
    /// The `conditionalRevealMessage` that is sent.
    pub wrapped: proto::Message,
}
impl std::fmt::Debug for Encrypted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encrypted")
            .field("reveal_key_id", &self.reveal_key_id)
            .finish_non_exhaustive()
    }
}

/// The random parts of [`encrypt`]; tests pass fixed ones.
pub struct Randomness {
    pub reveal_key: [u8; REVEAL_KEY_BYTES],
    pub reveal_key_id: String,
    pub message_secret: [u8; 32],
    pub enc_iv: [u8; REVEAL_IV_BYTES],
}
impl Randomness {
    pub fn generate() -> Self {
        let mut reveal_key = [0; REVEAL_KEY_BYTES];
        let mut message_secret = [0; 32];
        let mut enc_iv = [0; REVEAL_IV_BYTES];
        for bytes in [&mut reveal_key[..], &mut message_secret, &mut enc_iv] {
            getrandom::fill(bytes).expect("system random source");
        }
        Self {
            reveal_key,
            reveal_key_id: crate::username::session_id(),
            message_secret,
            enc_iv,
        }
    }
}

/// Wraps a message for scheduling, as WAWebScheduledMsgSenderJob does: the
/// message (with its `messageSecret`, or a new one) encrypted with AES-256-GCM
/// under a random 32-byte reveal key, inside a `conditionalRevealMessage` that
/// carries the same `messageSecret`.
pub fn encrypt(
    message: &proto::Message,
    random: Randomness,
) -> Result<Encrypted, crate::crypto::Error> {
    let message_secret = message
        .message_context_info
        .as_ref()
        .and_then(|c| c.message_secret.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| random.message_secret.to_vec());
    let mut inner = message.clone();
    inner
        .message_context_info
        .get_or_insert_with(Default::default)
        .message_secret = Some(message_secret.clone());
    let enc_payload = crate::crypto::aes_encrypt_gcm(
        &inner.encode_to_vec(),
        &random.reveal_key,
        &random.enc_iv,
        &[],
    )?;
    let wrapped = proto::Message {
        conditional_reveal_message: Some(Box::new(proto::message::ConditionalRevealMessage {
            conditional_reveal_message_type: Some(
                proto::message::conditional_reveal_message::ConditionalRevealMessageType::ScheduledMessage
                    as i32,
            ),
            enc_iv: Some(random.enc_iv.to_vec()),
            enc_payload: Some(enc_payload.clone()),
            reveal_key_id: Some(random.reveal_key_id.clone()),
        })),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(message_secret.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    Ok(Encrypted {
        reveal_key: random.reveal_key,
        reveal_key_id: random.reveal_key_id,
        enc_iv: random.enc_iv,
        enc_payload,
        message_secret,
        wrapped,
    })
}

/// `<meta type="scheduled_message">` for a send: `st` and the key to schedule,
/// only the key ID to unschedule (upstream's `buildScheduledMessageMetaNode`).
pub fn meta_node(reveal_key_id: &str, schedule: Option<(u64, &[u8])>) -> BinaryNode {
    let mut meta = BinaryNode::new("meta").attr("type", "scheduled_message");
    let mut key = BinaryNode::new("key").attr("rkid", reveal_key_id);
    if let Some((timestamp, reveal_key)) = schedule {
        meta = meta.attr("st", timestamp.to_string());
        key = key.with_content(NodeContent::Bytes(reveal_key.to_vec()));
    }
    meta.with_content(NodeContent::Children(vec![key]))
}

/// Why scheduling or unscheduling a message failed before or after it reached
/// WhatsApp (upstream's Boom codes).
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    /// 400: the message, chat or time can't be scheduled.
    #[error("{0}")]
    Invalid(String),
    /// 419: WhatsApp's NACK when a chat already has the most scheduled messages.
    #[error("This chat already has as many scheduled messages as WhatsApp allows")]
    Limit,
    /// 404: no scheduled message from this socket has this key (also after a
    /// restart: what was sent is kept in memory unless the cache persists).
    #[error("No scheduled message from this socket has this key")]
    NotFound,
    /// 404: posted or unscheduled already.
    #[error("This scheduled message was already posted or unscheduled")]
    Gone,
}
impl SendError {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Invalid(_) => 400,
            Self::Limit => LIMIT_NACK_CODE,
            Self::NotFound | Self::Gone => 404,
        }
    }
}
