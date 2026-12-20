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
}
impl std::fmt::Debug for Entry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending(p) => f.debug_tuple("Pending").field(p).finish(),
            Self::Orphan(_) => f.write_str("Orphan(<redacted>)"),
            Self::Cancelled => f.write_str("Cancelled"),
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
