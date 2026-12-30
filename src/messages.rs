//! Message envelopes and protobuf payloads, independent of socket receipt processing.
pub mod addon;
pub mod addon_send;
pub mod association;
pub mod encrypted;
pub use encrypted::*;
pub mod generation;
pub mod group_effects;
pub mod inbox;
pub mod incoming;
pub mod own;
pub mod protocol;
pub mod secret_crypto;
pub mod secrets;
pub mod status;
pub mod updates;
use crate::{
    binary::{BinaryNode, NodeContent},
    crypto,
    jid::{self, Jid},
    proto,
    retry::Reason,
    signal,
};
use prost::Message as _;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid message stanza: {0}")]
    Envelope(&'static str),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid message padding")]
    Padding,
    #[error("invalid message ID input")]
    Id,
    #[error("unknown encrypted message type")]
    EncryptionType,
    #[error(transparent)]
    Crypto(#[from] crypto::Error),
    #[error(transparent)]
    SecretCrypto(#[from] secret_crypto::Error),
    #[error(transparent)]
    Signal(#[from] signal::Error),
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    /// A stanza needs the status session and the decryptor has none
    /// (upstream 7.3.1's `UNSUPPORTED_STATUS_SESSION_ERROR_TEXT`).
    #[error("Signal repository does not support status sessions")]
    UnsupportedStatusSession,
}

pub fn pad_with_byte(message: &[u8], random_byte: u8) -> Vec<u8> {
    let length = usize::from((random_byte & 15) + 1);
    let mut result = Vec::with_capacity(message.len() + length);
    result.extend_from_slice(message);
    result.resize(message.len() + length, length as u8);
    result
}

/// Source-compatible: checks the final length byte, without validating every pad byte.
pub fn unpad(message: &[u8]) -> Result<&[u8], Error> {
    let length = usize::from(*message.last().ok_or(Error::Padding)?);
    message
        .get(..message.len().checked_sub(length).ok_or(Error::Padding)?)
        .ok_or(Error::Padding)
}

pub fn encode(message: &proto::Message) -> Result<Vec<u8>, Error> {
    let mut byte = [0];
    getrandom::fill(&mut byte).map_err(|_| crypto::Error::Random)?;
    Ok(pad_with_byte(&message.encode_to_vec(), byte[0]))
}

fn hex_upper(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789ABCDEF";
    bytes
        .iter()
        .flat_map(|b| {
            [
                char::from(HEX[usize::from(b >> 4)]),
                char::from(HEX[usize::from(b & 15)]),
            ]
        })
        .collect()
}

pub fn generate_id() -> Result<String, Error> {
    let mut bytes = [0; 18];
    getrandom::fill(&mut bytes).map_err(|_| crypto::Error::Random)?;
    Ok(format!("3EB0{}", hex_upper(&bytes)))
}

/// Deterministic equivalent of generateMessageIDV2 for a timestamp in seconds.
pub fn id_v2_with(user: Option<&str>, timestamp: u64, random: &[u8; 16]) -> Result<String, Error> {
    let mut data = [0; 44];
    data[..8].copy_from_slice(&timestamp.to_be_bytes());
    if let Some(id) = user.and_then(Jid::parse).filter(|j| !j.user.is_empty()) {
        // Buffer.write uses a UTF-16 character offset for the suffix, but UTF-8 bytes for the user.
        let offset = 8 + id.user.encode_utf16().count();
        if offset > data.len() {
            return Err(Error::Id);
        }
        write_utf8(&mut data[8..], &id.user);
        write_utf8(&mut data[offset..], "@c.us");
    }
    data[28..].copy_from_slice(random);
    Ok(format!("3EB0{}", hex_upper(&crypto::sha256(&data)[..9])))
}

fn write_utf8(destination: &mut [u8], text: &str) {
    let mut length = text.len().min(destination.len());
    while !text.is_char_boundary(length) {
        length -= 1;
    }
    destination[..length].copy_from_slice(&text.as_bytes()[..length]);
}

pub fn generate_id_v2(user: Option<&str>) -> Result<String, Error> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| crypto::Error::Random)?;
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Id)?
        .as_secs();
    id_v2_with(user, timestamp, &bytes)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressingContext {
    pub addressing_mode: String,
    pub sender_alt: Option<String>,
    pub recipient_alt: Option<String>,
}
fn attr(node: &BinaryNode, name: &str) -> Option<String> {
    node.attrs.get(name).cloned()
}
fn truthy_attr(node: &BinaryNode, name: &str) -> Option<String> {
    attr(node, name).filter(|s| !s.is_empty())
}
pub fn addressing_context(node: &BinaryNode) -> AddressingContext {
    let sender = truthy_attr(node, "participant").or_else(|| attr(node, "from"));
    let recipient = truthy_attr(node, "recipient");
    let mode = truthy_attr(node, "addressing_mode").unwrap_or_else(|| {
        if sender.is_some_and(|s| s.ends_with("lid")) {
            "lid"
        } else {
            "pn"
        }
        .into()
    });
    let suffix = if mode == "lid" { "pn" } else { "lid" };
    // Upstream #3267: in our own message to someone, `peer_recipient_*`
    // names the recipient, not us, so it is no sender alternate.
    let prefixes: &[&str] = if recipient.is_some() {
        &["participant", "sender"]
    } else {
        &["participant", "sender", "peer_recipient"]
    };
    let recipient_is_lid = match &recipient {
        Some(recipient) => is_lid_address(recipient),
        None => mode == "lid",
    };
    let recipient_suffix = if recipient_is_lid { "pn" } else { "lid" };
    AddressingContext {
        addressing_mode: mode,
        sender_alt: prefixes
            .iter()
            .find_map(|prefix| truthy_attr(node, &format!("{prefix}_{suffix}"))),
        recipient_alt: ["peer_recipient", "recipient"]
            .iter()
            .find_map(|prefix| truthy_attr(node, &format!("{prefix}_{recipient_suffix}"))),
    }
}
/// The device of a message's author (upstream #3615's `getSenderDevice`):
/// WhatsApp writes the phone, device 0, without a device number; channels and
/// bots have no devices.
fn sender_device(author: &str) -> Option<u16> {
    if author.ends_with("@newsletter") || jid::is_bot_jid(author) {
        return None;
    }
    Some(
        Jid::parse(author)
            .and_then(|j| j.device)
            .unwrap_or(jid::device_id::PRIMARY),
    )
}
/// A LID, hosted LIDs included (upstream's `isLidUser || isHostedLidUser`).
pub(crate) fn is_lid_address(address: &str) -> bool {
    Jid::parse(address).is_some_and(|j| j.is_lid_user() || j.is_hosted_lid_user())
}

/// Runtime key properties absent from the WAProto MessageKey schema.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct KeyMetadata {
    pub remote_jid_alt: Option<String>,
    pub remote_jid_username: Option<String>,
    pub participant_alt: Option<String>,
    pub participant_username: Option<String>,
    pub addressing_mode: String,
    pub is_view_once: bool,
    #[serde(alias = "server_id")]
    pub server_id: Option<String>,
    /// The sender's device that sent the message (upstream master #3615,
    /// `key.device`): 0 is their phone, see [`crate::jid::device_id`].
    /// `None` for channels and bots, for history, and for keys saved before
    /// it existed.
    pub device: Option<u16>,
}
impl KeyMetadata {
    const NAMES: [&str; 8] = [
        "remoteJidAlt",
        "remoteJidUsername",
        "participantAlt",
        "participantUsername",
        "addressingMode",
        "isViewOnce",
        "server_id",
        "device",
    ];
    /// Write the properties onto a JSON message key as upstream's runtime
    /// key carries them: unset ones are absent, `isViewOnce` appears only
    /// when true and the newsletter id keeps its stanza name `server_id`.
    pub fn apply(&self, key: &mut serde_json::Value) {
        let Some(key) = key.as_object_mut() else {
            return;
        };
        let text = [
            &self.remote_jid_alt,
            &self.remote_jid_username,
            &self.participant_alt,
            &self.participant_username,
        ];
        for (name, value) in Self::NAMES.iter().zip(text) {
            if let Some(value) = value {
                key.insert((*name).into(), value.clone().into());
            }
        }
        if !self.addressing_mode.is_empty() {
            key.insert("addressingMode".into(), self.addressing_mode.clone().into());
        }
        if self.is_view_once {
            key.insert("isViewOnce".into(), true.into());
        }
        if let Some(id) = &self.server_id {
            key.insert("server_id".into(), id.clone().into());
        }
        if let Some(device) = self.device {
            key.insert("device".into(), device.into());
        }
    }
    /// The properties without `device`: the key of the message an edit or a
    /// delete changes, which may come from another device (upstream
    /// #3615's `getChangedMessageKey`).
    pub fn without_device(&self) -> Self {
        Self {
            device: None,
            ..self.clone()
        }
    }
    /// The properties `apply` wrote onto a JSON key; `None` when it has none.
    pub fn from_key(key: &serde_json::Value) -> Option<Self> {
        let fields = key.as_object()?;
        if !Self::NAMES.iter().any(|name| fields.contains_key(*name)) {
            return None;
        }
        serde_json::from_value(key.clone()).ok()
    }
}

/// Runtime receive properties associated with a protobuf message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnvelopeMetadata {
    pub key_metadata: KeyMetadata,
    pub category: Option<String>,
    pub retry_count: Option<u32>,
    pub author: String,
    pub sender: String,
    /// Upstream builds this message as a protobufjs WebMessageInfo
    /// (`fromObject`) rather than the plain object a received envelope is,
    /// so its JSON has only schema fields, enum names and string longs.
    #[serde(default)]
    pub protobuf: bool,
    /// Upstream filled this message's `messageSecret` into a plain-object
    /// `messageContextInfo` (a revealed scheduled message), so that object's
    /// scalar fields are written as `JSON.stringify` writes them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plain_context_info: bool,
    /// `statusKind` and `isGroupStatus` (upstream 7.3.1).
    #[serde(default, skip_serializing_if = "status::StatusInfo::is_empty")]
    pub status: status::StatusInfo,
}
impl From<&Envelope> for EnvelopeMetadata {
    fn from(envelope: &Envelope) -> Self {
        Self {
            key_metadata: envelope.key_metadata.clone(),
            category: envelope.category.clone(),
            retry_count: envelope.retry_count,
            author: envelope.author.clone(),
            sender: envelope.sender.clone(),
            protobuf: envelope.protobuf,
            plain_context_info: false,
            status: envelope.status,
        }
    }
}
#[derive(Clone, PartialEq)]
pub struct Envelope {
    pub message: proto::WebMessageInfo,
    pub key_metadata: KeyMetadata,
    pub category: Option<String>,
    pub retry_count: Option<u32>,
    pub author: String,
    pub sender: String,
    /// See `EnvelopeMetadata::protobuf`.
    pub protobuf: bool,
    /// `statusKind` and `isGroupStatus` (upstream 7.3.1).
    pub status: status::StatusInfo,
}
impl std::fmt::Debug for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Envelope")
            .field("key", &self.message.key)
            .field("author", &self.author)
            .field("sender", &self.sender)
            .finish_non_exhaustive()
    }
}

pub fn decode_node(node: &BinaryNode, me: &str, me_lid: &str) -> Result<Envelope, Error> {
    decode(node, me, me_lid, false, false)
}
/// [`decode_node`]; with `bot_chat` (`Config::decrypt_addons`), our own
/// devices' copies of a message we sent a Meta AI `@bot` belong to the bot's
/// chat, not to our own, as upstream master's `decodeMessageNode` does
/// (ddf6a96b, 2026-10-14; not in 7.3.1), and the bot's reply is looked up
/// under that chat.
pub(crate) fn decode_node_with(
    node: &BinaryNode,
    me: &str,
    me_lid: &str,
    bot_chat: bool,
) -> Result<Envelope, Error> {
    decode(node, me, me_lid, false, bot_chat)
}
/// [`decode_node`] that also takes a 1:1 stanza from a Meta AI `@bot` JID,
/// as upstream 7.1.0's `decodeMessageNode` does (793d8847). Only the
/// `Config::decrypt_addons` msmsg route uses it, so with the flag off a
/// stanza from `@bot` stays undecodable.
pub(crate) fn decode_bot_node(
    node: &BinaryNode,
    me: &str,
    me_lid: &str,
) -> Result<Envelope, Error> {
    decode(node, me, me_lid, true, true)
}
fn decode(
    node: &BinaryNode,
    me: &str,
    me_lid: &str,
    meta_ai: bool,
    own_bot_chat: bool,
) -> Result<Envelope, Error> {
    let id = truthy_attr(node, "id").ok_or(Error::Envelope("missing id"))?;
    let from = truthy_attr(node, "from").ok_or(Error::Envelope("missing from"))?;
    let jid = Jid::parse(&from).ok_or(Error::Envelope("unknown message type"))?;
    let participant = attr(node, "participant");
    let recipient = truthy_attr(node, "recipient");
    // Upstream #3421: a phone number and a LID can share their digits, so a
    // LID is only compared with our LID, and anything else with our number.
    let is_me = |s: &str| {
        if is_lid_address(s) {
            !me_lid.is_empty() && jid::are_same_user(s, me_lid)
        } else {
            jid::are_same_user(s, me)
        }
    };
    let (chat, author, from_me, is_chat) = if jid.is_pn_user()
        || jid.is_lid_user()
        || jid.is_hosted_pn_user()
        || jid.is_hosted_lid_user()
        || (meta_ai && jid.is_meta_ai())
    {
        let chat = if let Some(recipient) = recipient.clone().filter(|s| {
            !Jid::parse(s).is_some_and(|j| j.is_meta_ai()) || (own_bot_chat && is_me(&from))
        }) {
            if !is_me(&from) {
                return Err(Error::Envelope(
                    "recipient present, but message not from me",
                ));
            }
            recipient
        } else {
            from.clone()
        };
        (chat, from.clone(), is_me(&from), true)
    } else if jid.is_group() || jid.is_broadcast() {
        let author = participant
            .clone()
            .filter(|s| !s.is_empty())
            .ok_or(Error::Envelope("missing participant"))?;
        // Upstream 7.3.1 (#2904): a broadcast is ours also when the
        // participant is our LID.
        let from_me = is_me(&author);
        (from.clone(), author, from_me, false)
    } else if jid.is_newsletter() {
        (from.clone(), from.clone(), is_me(&from), false)
    } else {
        return Err(Error::Envelope("unknown message type"));
    };
    let context = addressing_context(node);
    let group = Jid::parse(&chat).is_some_and(|j| j.is_group());
    let broadcast = Jid::parse(&chat).is_some_and(|j| j.is_broadcast());
    // Rust's uint64 protobuf timestamp cannot represent JavaScript NaN/negative values.
    let timestamp = node
        .attrs
        .get("t")
        .ok_or(Error::Envelope("missing timestamp"))?
        .parse()
        .map_err(|_| Error::Envelope("invalid timestamp"))?;
    let key_metadata = KeyMetadata {
        // Upstream #3267: our own message to someone takes the recipient's
        // alternate, not ours.
        remote_jid_alt: (!group && !broadcast)
            .then(|| {
                if from_me && recipient.as_deref() == Some(chat.as_str()) {
                    context.recipient_alt.clone()
                } else {
                    context.sender_alt.clone()
                }
            })
            .flatten(),
        // Upstream 7.2.3 (#3155): incoming 1:1 messages name the sender in `username`;
        // our own carry the recipient's in `peer_recipient_username` / `recipient_username`.
        remote_jid_username: (!group && !broadcast)
            .then(|| {
                if from_me {
                    truthy_attr(node, "peer_recipient_username")
                        .or_else(|| attr(node, "recipient_username"))
                } else {
                    truthy_attr(node, "username")
                        .or_else(|| truthy_attr(node, "peer_recipient_username"))
                        .or_else(|| attr(node, "recipient_username"))
                }
            })
            .flatten(),
        participant_alt: (group || broadcast).then_some(context.sender_alt).flatten(),
        participant_username: participant
            .as_ref()
            .filter(|s| !s.is_empty())
            .and_then(|_| {
                truthy_attr(node, "participant_username").or_else(|| {
                    (chat == "status@broadcast" && !from_me)
                        .then(|| attr(node, "username"))
                        .flatten()
                })
            }),
        addressing_mode: context.addressing_mode,
        server_id: jid
            .is_newsletter()
            .then(|| truthy_attr(node, "server_id"))
            .flatten(),
        device: sender_device(&author),
        ..Default::default()
    };
    Ok(Envelope {
        message: proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some(chat.clone()),
                from_me: Some(from_me),
                id: Some(id),
                participant,
            }),
            message_timestamp: Some(timestamp),
            push_name: attr(node, "notify"),
            broadcast: Some(jid.is_broadcast()),
            status: from_me.then_some(proto::web_message_info::Status::ServerAck as i32),
            ..Default::default()
        },
        key_metadata,
        category: attr(node, "category"),
        retry_count: None,
        author: author.clone(),
        sender: if is_chat { author } else { chat },
        protobuf: false,
        status: status::StatusInfo::of_stanza(node),
    })
}

/// Synchronous decryption backend. Call from a blocking executor in async applications.
pub trait Decryptor {
    /// Resolve the author first; return nonfatal mapping/migration diagnostics.
    fn prepare_envelope(
        &self,
        _node: &BinaryNode,
        _author: &str,
        _encrypted: bool,
    ) -> Result<Vec<Error>, Error> {
        Ok(Vec::new())
    }
    fn decrypt_direct(
        &self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error>;
    /// [`Self::decrypt_direct`] on the chat or the status session (upstream
    /// 7.3.1's `decryptMessage({ sessionScope })`). The default has no status
    /// sessions: it refuses the status scope with
    /// [`Error::UnsupportedStatusSession`], as upstream does for a repository
    /// without `supportsStatusSessions`.
    fn decrypt_direct_scoped(
        &self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
        scope: signal::direct::Scope,
    ) -> Result<Vec<u8>, Error> {
        match scope {
            signal::direct::Scope::Chat => self.decrypt_direct(author, kind, ciphertext),
            signal::direct::Scope::Status => Err(Error::UnsupportedStatusSession),
        }
    }
    fn decrypt_group(
        &self,
        sender: &str,
        author: &str,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error>;
    fn process_distribution(
        &self,
        author: &str,
        distribution: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), Error>;
    /// Runs the decrypts of one stanza from `author`. [`SignalDecryptor`] runs
    /// them in one store transaction, each part under its own savepoint, so a
    /// stanza's parts are committed together or not at all. The default calls
    /// the methods above one by one.
    fn stanza(
        &self,
        author: &str,
        work: &mut dyn FnMut(&mut dyn StanzaDecryptor) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let _ = author;
        work(&mut PerCall(self))
    }
}
/// The decrypt operations available while one stanza is decrypted (see
/// [`Decryptor::stanza`]).
pub trait StanzaDecryptor {
    fn decrypt_direct(
        &mut self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error>;
    /// [`Decryptor::decrypt_direct_scoped`] within the stanza; the default
    /// refuses the status scope.
    fn decrypt_direct_scoped(
        &mut self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
        scope: signal::direct::Scope,
    ) -> Result<Vec<u8>, Error> {
        match scope {
            signal::direct::Scope::Chat => self.decrypt_direct(author, kind, ciphertext),
            signal::direct::Scope::Status => Err(Error::UnsupportedStatusSession),
        }
    }
    fn decrypt_group(
        &mut self,
        sender: &str,
        author: &str,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error>;
    fn process_distribution(
        &mut self,
        author: &str,
        distribution: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), Error>;
    /// Keep a fully decrypted stanza in the durable inbox, in this stanza's
    /// transaction; returns its row. A failure never fails the stanza: the
    /// message is then delivered as without the inbox. The default keeps
    /// nothing.
    fn keep(&mut self, key_id: &str, data: &[u8]) -> Option<i64> {
        let _ = (key_id, data);
        None
    }
}
struct PerCall<'a, D: ?Sized>(&'a D);
impl<D: Decryptor + ?Sized> StanzaDecryptor for PerCall<'_, D> {
    fn decrypt_direct(
        &mut self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        self.0.decrypt_direct(author, kind, ciphertext)
    }
    fn decrypt_direct_scoped(
        &mut self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
        scope: signal::direct::Scope,
    ) -> Result<Vec<u8>, Error> {
        self.0
            .decrypt_direct_scoped(author, kind, ciphertext, scope)
    }
    fn decrypt_group(
        &mut self,
        sender: &str,
        author: &str,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        self.0.decrypt_group(sender, author, ciphertext)
    }
    fn process_distribution(
        &mut self,
        author: &str,
        distribution: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), Error> {
        self.0.process_distribution(author, distribution)
    }
}
/// [`SignalDecryptor`]'s stanza: every operation runs in `tx`.
struct SignalStanza<'a, 't> {
    tx: &'a mut crate::auth::AuthTransaction<'t>,
    author: &'a str,
    inbox: bool,
    /// The author's session address, resolved before the transaction (the
    /// mapping lookup takes the store's lock).
    address: Result<String, signal::Error>,
}
impl SignalStanza<'_, '_> {
    fn address(&mut self, author: &str) -> Result<String, Error> {
        if author != self.author {
            return Err(Error::Envelope("stanza author mismatch"));
        }
        match &self.address {
            Ok(address) => Ok(address.clone()),
            Err(_) => Err(
                std::mem::replace(&mut self.address, Err(signal::Error::Address))
                    .unwrap_err()
                    .into(),
            ),
        }
    }
}
impl StanzaDecryptor for SignalStanza<'_, '_> {
    fn decrypt_direct(
        &mut self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        self.decrypt_direct_scoped(author, kind, ciphertext, signal::direct::Scope::Chat)
    }
    fn decrypt_direct_scoped(
        &mut self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
        scope: signal::direct::Scope,
    ) -> Result<Vec<u8>, Error> {
        let address = self.address(author)?;
        Ok(self.tx.savepoint(|tx| {
            signal::direct::Repository::decrypt_scoped_in_transaction(
                tx,
                author,
                &address,
                kind,
                ciphertext,
                crate::crypto::KeyPair::generate,
                scope,
            )
        })?)
    }
    fn decrypt_group(
        &mut self,
        sender: &str,
        author: &str,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        let name = signal::SenderKeyName::new(sender, author)?;
        Ok(self
            .tx
            .savepoint(|tx| signal::group::decrypt_in_transaction(tx, &name, ciphertext))?)
    }
    fn process_distribution(
        &mut self,
        author: &str,
        distribution: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), Error> {
        let (name, bytes) = distribution_target(author, distribution)?;
        Ok(self
            .tx
            .savepoint(|tx| signal::group::process_distribution_in_transaction(tx, &name, bytes))?)
    }
    fn keep(&mut self, key_id: &str, data: &[u8]) -> Option<i64> {
        if !self.inbox {
            return None;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        match self.tx.savepoint(|tx| tx.inbox_put(key_id, data, now)) {
            Ok(seq) => Some(seq),
            Err(error) => {
                tracing::error!(?error, "could not keep a message in the durable inbox");
                crate::metrics::count("baileys_inbox_write_failures_total", &[]);
                None
            }
        }
    }
}
#[derive(Debug)]
enum StanzaError {
    Store(crate::auth::Error),
    Work(Error),
}
impl From<crate::auth::Error> for StanzaError {
    fn from(error: crate::auth::Error) -> Self {
        Self::Store(error)
    }
}
/// The sender key a distribution message is for, and its bytes.
fn distribution_target<'a>(
    author: &str,
    distribution: &'a proto::message::SenderKeyDistributionMessage,
) -> Result<(signal::SenderKeyName, &'a [u8]), Error> {
    let group = distribution
        .group_id
        .as_deref()
        .ok_or(Error::Envelope("missing distribution group"))?;
    // Upstream 7.0.2 (GHSA-6v5f-rv4q-qmqr): the group id comes from the
    // sender and becomes part of a key store id, so only well-formed group
    // and broadcast JIDs are accepted.
    if !is_sender_key_group_id(group) {
        return Err(Error::Envelope(
            "Invalid group ID in sender key distribution message",
        ));
    }
    let bytes = distribution
        .axolotl_sender_key_distribution_message
        .as_deref()
        .ok_or(Error::Envelope("missing distribution bytes"))?;
    Ok((signal::SenderKeyName::new(group, author)?, bytes))
}

/// Learns PN/LID envelope mappings and migrates the PN's open sessions to its LID.
#[derive(Clone)]
pub struct SignalDecryptor {
    pub direct: signal::direct::Repository,
    pub group: signal::group::Repository,
    /// Rust-only: keep each fully decrypted stanza in the durable inbox, in
    /// the transaction that used its keys (DURABLE_INBOX.md).
    inbox: bool,
}
impl SignalDecryptor {
    pub fn new(store: crate::auth::SqliteAuthStore) -> Self {
        Self {
            direct: signal::direct::Repository::new(store.clone()),
            group: signal::group::Repository::new(store),
            inbox: false,
        }
    }
    /// Keep decrypted stanzas in the durable inbox (off by default).
    pub fn with_inbox(mut self, inbox: bool) -> Self {
        self.inbox = inbox;
        self
    }
}
impl Decryptor for SignalDecryptor {
    fn prepare_envelope(
        &self,
        node: &BinaryNode,
        author: &str,
        encrypted: bool,
    ) -> Result<Vec<Error>, Error> {
        let Some(jid) = Jid::parse(author) else {
            return Ok(Vec::new());
        };
        if jid.is_lid_user() || jid.is_hosted_lid_user() {
            return Ok(Vec::new());
        }
        let mapping = self.direct.lid_mapping();
        let existing = mapping.get_lid_for_pn(author)?;
        let Some(alt) = addressing_context(node)
            .sender_alt
            .filter(|s| Jid::parse(s).is_some_and(|j| j.is_lid_user()))
        else {
            return Ok(Vec::new());
        };
        if !encrypted || !jid.is_pn_user() || existing.is_some() {
            return Ok(Vec::new());
        }
        // Upstream persists the mapping before migration and retains it if migration fails.
        let result = (|| {
            mapping.store_mappings(&[signal::mapping::Mapping {
                pn: author.into(),
                lid: alt.clone(),
            }])?;
            self.direct.migrate_session(author, &alt)?;
            Ok::<_, signal::Error>(())
        })();
        Ok(result.err().map(Error::Signal).into_iter().collect())
    }
    fn decrypt_direct(
        &self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        Ok(self.direct.decrypt(author, kind, ciphertext)?)
    }
    fn decrypt_direct_scoped(
        &self,
        author: &str,
        kind: signal::direct::MessageType,
        ciphertext: &[u8],
        scope: signal::direct::Scope,
    ) -> Result<Vec<u8>, Error> {
        Ok(self
            .direct
            .decrypt_scoped(author, kind, ciphertext, scope)?)
    }
    fn decrypt_group(
        &self,
        sender: &str,
        author: &str,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        Ok(self
            .group
            .decrypt(&signal::SenderKeyName::new(sender, author)?, ciphertext)?)
    }
    fn process_distribution(
        &self,
        author: &str,
        distribution: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), Error> {
        let (name, bytes) = distribution_target(author, distribution)?;
        Ok(self.group.process_distribution(&name, bytes)?)
    }
    fn stanza(
        &self,
        author: &str,
        work: &mut dyn FnMut(&mut dyn StanzaDecryptor) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let address = self.direct.address(author);
        self.direct
            .store()
            .transaction_with_error(|tx| {
                work(&mut SignalStanza {
                    tx,
                    author,
                    inbox: self.inbox,
                    address,
                })
                .map_err(StanzaError::Work)
            })
            .map_err(|error| match error {
                StanzaError::Store(error) => Error::Signal(error.into()),
                StanzaError::Work(error) => error,
            })
    }
}

/// Upstream's SENDER_KEY_GROUP_ID: a group (`123-456@g.us`, `120363...@g.us`)
/// or broadcast (`status@broadcast`, `123@broadcast`) JID.
/// Unwraps a message our phone sent (`deviceSentMessage`). The phone puts the
/// message-level context, and with it the poll's `messageSecret`, on the
/// wrapper, so it is merged into the inner message: the inner message's own
/// fields win, and an empty inner `threadId` keeps the outer one. Upstream
/// master `cf1b1ed` (after 7.1.0); 7.0.2 dropped the outer context.
pub fn unwrap_device_sent_message(mut message: proto::Message) -> proto::Message {
    let Some(mut inner) = message
        .device_sent_message
        .as_mut()
        .and_then(|d| d.message.take())
        .map(|inner| *inner)
    else {
        return message;
    };
    let Some(outer) = message.message_context_info.take() else {
        return inner;
    };
    let Some(own) = inner.message_context_info.take() else {
        inner.message_context_info = Some(outer);
        return inner;
    };
    inner.message_context_info = Some(proto::MessageContextInfo {
        device_list_metadata: own.device_list_metadata.or(outer.device_list_metadata),
        device_list_metadata_version: own
            .device_list_metadata_version
            .or(outer.device_list_metadata_version),
        message_secret: own.message_secret.or(outer.message_secret),
        padding_bytes: own.padding_bytes.or(outer.padding_bytes),
        message_add_on_duration_in_secs: own
            .message_add_on_duration_in_secs
            .or(outer.message_add_on_duration_in_secs),
        bot_message_secret: own.bot_message_secret.or(outer.bot_message_secret),
        bot_metadata: own.bot_metadata.or(outer.bot_metadata),
        reporting_token_version: own
            .reporting_token_version
            .or(outer.reporting_token_version),
        message_add_on_expiry_type: own
            .message_add_on_expiry_type
            .or(outer.message_add_on_expiry_type),
        message_association: own.message_association.or(outer.message_association),
        capi_created_group: own.capi_created_group.or(outer.capi_created_group),
        support_payload: own.support_payload.or(outer.support_payload),
        limit_sharing: own.limit_sharing.or(outer.limit_sharing),
        limit_sharing_v2: own.limit_sharing_v2.or(outer.limit_sharing_v2),
        thread_id: if own.thread_id.is_empty() {
            outer.thread_id
        } else {
            own.thread_id
        },
        weblink_render_config: own.weblink_render_config.or(outer.weblink_render_config),
        tee_bot_metadata: own.tee_bot_metadata.or(outer.tee_bot_metadata),
        account_encryption_attestation: own
            .account_encryption_attestation
            .or(outer.account_encryption_attestation),
        associated_primary_identity_key: own
            .associated_primary_identity_key
            .or(outer.associated_primary_identity_key),
        tee_context_anchor_message_id: own
            .tee_context_anchor_message_id
            .or(outer.tee_context_anchor_message_id),
        acp2_setting: own.acp2_setting.or(outer.acp2_setting),
        chat_mode_future_proof: own.chat_mode_future_proof.or(outer.chat_mode_future_proof),
    });
    inner
}
pub fn is_sender_key_group_id(id: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if let Some(user) = id.strip_suffix("@g.us") {
        match user.split_once('-') {
            Some((a, b)) => digits(a) && digits(b),
            None => digits(user),
        }
    } else if let Some(user) = id.strip_suffix("@broadcast") {
        user == "status" || digits(user)
    } else {
        false
    }
}
/// Distribution failures are reported separately; source behavior keeps the decoded content.
#[derive(Debug)]
pub struct Decrypted {
    pub envelope: Envelope,
    pub distribution_errors: Vec<Error>,
    pub mapping_errors: Vec<Error>,
    /// Each decrypted `Message` protobuf before decoding, unknown fields included.
    pub raw: Vec<Vec<u8>>,
    /// Why decryption failed, for a retry receipt; `None` also for failures
    /// WhatsApp Web reports no reason for.
    pub retry_reason: Option<Reason>,
    /// The durable-inbox row this stanza was kept in, if any.
    pub inbox_seq: Option<i64>,
}

/// One decrypted `Message` protobuf of a received stanza, exactly as the sender
/// encoded it, including what this library's schema does not know and what it
/// hides from events (key shares inside protocol messages, sender-key
/// distributions), so treat it like the session's own secrets. Not upstream.
#[derive(Debug, Clone, PartialEq)]
pub struct RawMessage {
    pub key: proto::MessageKey,
    pub bytes: std::sync::Arc<Vec<u8>>,
}

pub fn decrypt_node(
    node: &BinaryNode,
    me: &str,
    me_lid: &str,
    repository: &impl Decryptor,
) -> Result<Decrypted, Error> {
    decrypt_node_with(node, me, me_lid, repository, DecryptOptions::default())
}
/// How [`decrypt_node_with`] reads a stanza; the default is [`decrypt_node`]'s.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DecryptOptions {
    /// Decode with `bot_chat` (`Config::decrypt_addons`, see [`decode_node_with`]).
    pub bot_chat: bool,
    /// When status stanzas use the status session (`Config::status_session_mode`).
    pub status_mode: status::StatusSessionMode,
}
/// Upstream 7.2.0 (#3033, 1374b071): a group direct send (a history bundle)
/// carries an empty `<enc type="skmsg" mediatype="group_history">` next to
/// the pairwise one, which is not decrypted.
fn empty_group_history_enc(child: &BinaryNode) -> bool {
    child.tag == "enc"
        && child.attrs.get("type").is_some_and(|t| t == "skmsg")
        && child
            .attrs
            .get("mediatype")
            .is_some_and(|t| t == "group_history")
        && matches!(&child.content, Some(NodeContent::Bytes(bytes)) if bytes.is_empty())
}
/// [`decrypt_node`] with [`DecryptOptions`]. A stanza's pairwise parts are
/// decrypted on the session [`status::session_scope`] picks; one that needs
/// the status session from a decryptor without them stops the stanza with
/// [`Error::UnsupportedStatusSession`], as upstream 7.3.1 does.
pub(crate) fn decrypt_node_with(
    node: &BinaryNode,
    me: &str,
    me_lid: &str,
    repository: &impl Decryptor,
    options: DecryptOptions,
) -> Result<Decrypted, Error> {
    let DecryptOptions {
        bot_chat,
        status_mode,
    } = options;
    let mut envelope = decode(node, me, me_lid, false, bot_chat)?;
    let scope = status::session_scope(node, status_mode);
    if scope == signal::direct::Scope::Status {
        tracing::debug!(
            id = ?node.attrs.get("id"),
            from = ?node.attrs.get("from"),
            "decrypting a status on the status session"
        );
    } else if envelope.status.status_kind.is_some() {
        tracing::debug!(
            id = ?node.attrs.get("id"),
            from = ?node.attrs.get("from"),
            session_scope = ?node.child("meta").and_then(|m| m.attrs.get("session_scope")),
            "decrypting a status on the chat session"
        );
    }
    // Upstream's `msgType === 'group'`.
    let group_stanza = node.attrs.get("from").is_some_and(|f| f.ends_with("@g.us"));
    let mut unsupported = false;
    let mut decryptables = 0;
    let mut distribution_errors = Vec::new();
    let mut mapping_errors = Vec::new();
    let mut raw = Vec::new();
    let mut first_failure = None;
    let mut failed = false;
    // Upstream master #3563: the group part decrypted to real content.
    let mut group_part_read = false;
    let mut inbox_seq = None;
    // Mappings and session migrations first: they commit on their own, and
    // the author's session address depends on them.
    for child in node.all_children() {
        if matches!(child.content, Some(NodeContent::Bytes(_)))
            && (child.tag == "enc" || child.tag == "plaintext")
            && !empty_group_history_enc(child)
        {
            mapping_errors.extend(repository.prepare_envelope(
                node,
                &envelope.author,
                child.tag != "plaintext",
            )?);
        }
    }
    let author = envelope.author.clone();
    repository.stanza(&author, &mut |stanza| {
        for child in node.all_children() {
            if unsupported {
                break;
            }
            if child.tag == "unavailable"
                && child.attrs.get("type").is_some_and(|s| s == "view_once")
            {
                envelope.key_metadata.is_view_once = true;
            }
            if child.tag == "enc"
                && let Some(count) = truthy_attr(child, "count")
            {
                envelope.retry_count = Some(
                    count
                        .parse()
                        .map_err(|_| Error::Envelope("invalid retry count"))?,
                );
            }
            let Some(NodeContent::Bytes(bytes)) = &child.content else {
                continue;
            };
            if child.tag == "verified_name" {
                let certificate = proto::VerifiedNameCertificate::decode(bytes.as_slice())?;
                let details = certificate
                    .details
                    .ok_or(Error::Envelope("missing verified name details"))?;
                envelope.message.verified_biz_name =
                    proto::verified_name_certificate::Details::decode(details.as_slice())?
                        .verified_name;
            }
            if child.tag != "enc" && child.tag != "plaintext" {
                continue;
            }
            if empty_group_history_enc(child) {
                continue;
            }
            decryptables += 1;
            let result = (|| {
                let plaintext = child.tag == "plaintext"
                    || child.attrs.get("type").is_some_and(|s| s == "plaintext");
                let buffer = if plaintext {
                    bytes.clone()
                } else {
                    match child.attrs.get("type").map(String::as_str) {
                        Some("skmsg") => {
                            stanza.decrypt_group(&envelope.sender, &envelope.author, bytes)?
                        }
                        Some("pkmsg") => stanza.decrypt_direct_scoped(
                            &envelope.author,
                            signal::direct::MessageType::PreKey,
                            bytes,
                            scope,
                        )?,
                        Some("msg") => stanza.decrypt_direct_scoped(
                            &envelope.author,
                            signal::direct::MessageType::Signal,
                            bytes,
                            scope,
                        )?,
                        _ => return Err(Error::EncryptionType),
                    }
                };
                let payload = if plaintext {
                    buffer.as_slice()
                } else {
                    unpad(&buffer)?
                };
                raw.push(payload.to_vec());
                let message = unwrap_device_sent_message(proto::Message::decode(payload)?);
                // Upstream 7.3.1: a group status post decrypted in a group.
                if message
                    .group_status_message_v2
                    .as_ref()
                    .is_some_and(|w| w.message.is_some())
                    && envelope
                        .message
                        .key
                        .as_ref()
                        .and_then(|k| k.remote_jid.as_deref())
                        .is_some_and(|chat| chat.ends_with("@g.us"))
                {
                    envelope.status.status_kind = Some(status::StatusKind::Group);
                }
                if let Some(distribution) = &message.sender_key_distribution_message
                    && let Err(error) = stanza.process_distribution(&envelope.author, distribution)
                {
                    distribution_errors.push(error);
                }
                if child.attrs.get("type").map(String::as_str) == Some("skmsg") {
                    group_part_read = has_content(&message);
                }
                if let Some(existing) = &mut envelope.message.message {
                    merge_message(existing, message);
                } else {
                    envelope.message.message = Some(message);
                }
                Ok::<_, Error>(())
            })();
            if let Err(error) = result {
                failed = true;
                let kind = match child.attrs.get("type").map(String::as_str) {
                    _ if child.tag == "plaintext" => "plaintext",
                    Some("pkmsg") => "pkmsg",
                    Some("msg") => "msg",
                    Some("skmsg") => "skmsg",
                    Some("plaintext") => "plaintext",
                    _ => "other",
                };
                crate::metrics::count("baileys_decrypt_failures_total", &[("type", kind)]);
                let message_type = if child.tag == "plaintext" {
                    Some("plaintext")
                } else {
                    child.attrs.get("type").map(String::as_str)
                };
                // libsignal's "No session record" is a direct-session lookup miss.
                let is_session_record_error = matches!(kind, "pkmsg" | "msg")
                    && matches!(error, Error::Signal(signal::Error::NoSession));
                tracing::error!(
                    ?error,
                    key = ?envelope.message.key,
                    message_type,
                    sender = %envelope.sender,
                    author = %envelope.author,
                    is_session_record_error,
                    "failed to decrypt message"
                );
                // libsignal's MessageCounterError for a used direct message key has
                // this text, so a redelivered stanza is nacked and dropped rather than
                // answered with a retry receipt (a group's old counter is retried).
                let used_key = matches!(kind, "pkmsg" | "msg")
                    && matches!(error, Error::Signal(signal::Error::Replay));
                // WhatsApp Web stops at a failed pairwise <enc>, so that failure is the
                // one it reports, not the missing sender key it causes. An already used
                // message key does not stop it.
                if !matches!(error, Error::Signal(signal::Error::Replay)) {
                    first_failure.get_or_insert(retry_reason(&error));
                }
                // A handshake whose one-time pre-key is gone: upstream 7.3.1's
                // libsignal text, which is retried.
                let reason = if matches!(error, Error::Signal(signal::Error::MissingPreKey)) {
                    incoming::MISSING_PRE_KEY.into()
                } else if used_key {
                    incoming::MISSING_KEYS.into()
                } else {
                    error.to_string()
                };
                // Upstream stops at a stanza its repository can't decrypt.
                unsupported = matches!(error, Error::UnsupportedStatusSession);
                ciphertext_stub(&mut envelope, reason);
            }
        }
        // Upstream master #3563: when every failure was an already used
        // pairwise key and the group part was read, the message is complete
        // (a redelivery whose handshake was read before). Decided after all
        // parts, as each failure replaces the stub of the one before.
        if group_part_read && first_failure.is_none() && failed {
            envelope.message.message_stub_type = None;
            envelope.message.message_stub_parameters.clear();
            failed = false;
        }
        // The durable inbox keeps a stanza only if it had content and every
        // part of it decrypted.
        // Not `peer` stanzas from our own phone (key shares, history
        // notifications): STRATEGY §4 keeps received messages only.
        if decryptables > 0
            && !failed
            && envelope.category.as_deref() != Some("peer")
            && let Some(key) = &envelope.message.key
        {
            match inbox::encode(node, &envelope, &raw) {
                Ok(data) => inbox_seq = stanza.keep(&inbox::key_id(key), &data),
                Err(error) => {
                    tracing::error!(?error, "could not keep a message in the durable inbox");
                    crate::metrics::count("baileys_inbox_write_failures_total", &[]);
                }
            }
        }
        Ok(())
    })?;
    if group_stanza && status::has_group_status_wrapper(envelope.message.message.as_ref()) {
        envelope.status.is_group_status = true;
    }
    // Upstream master #3271: a view-once message without content gets the
    // "absent" stub too.
    if decryptables == 0 {
        ciphertext_stub(&mut envelope, "Message absent from node".into());
    }
    Ok(Decrypted {
        envelope,
        distribution_errors,
        mapping_errors,
        raw,
        retry_reason: first_failure.flatten(),
        inbox_seq,
    })
}
/// The reason WhatsApp Web gives for a failed decryption, as upstream 7.2.2's
/// `toRetryReason`; it has none for the other errors.
fn retry_reason(error: &Error) -> Option<Reason> {
    fn signal_reason(error: &signal::Error) -> Option<Reason> {
        use crate::crypto::Error as Crypto;
        use signal::Error as E;
        Some(match error {
            E::Shared(error) => return signal_reason(error),
            E::NoSession => Reason::SignalErrorNoSession,
            E::Crypto(Crypto::PublicKey | Crypto::WeakPublicKey | Crypto::InvalidLength) => {
                Reason::SignalErrorInvalidKey
            }
            E::Mac | E::Crypto(Crypto::Authentication) => Reason::SignalErrorBadMac,
            E::Future => Reason::SignalErrorFutureMessage,
            E::Invalid
            | E::Version
            | E::Signature
            | E::Protobuf(_)
            | E::Crypto(Crypto::Padding) => Reason::SignalErrorInvalidMessage,
            _ => return None,
        })
    }
    match error {
        Error::Signal(error) => signal_reason(error),
        _ => None,
    }
}
/// Upstream's `hasContent` (master #3563): whether a message says or does
/// anything, beyond the fields that only carry keys or context.
fn has_content(message: &proto::Message) -> bool {
    let mut rest = message.clone();
    rest.sender_key_distribution_message = None;
    rest.fast_ratchet_key_sender_key_distribution_message = None;
    rest.group_root_key_share = None;
    rest.root_secret_distribute_message = None;
    rest.message_context_info = None;
    rest.status_link_preview_metadata = None;
    rest != proto::Message::default()
}
fn ciphertext_stub(envelope: &mut Envelope, error: String) {
    envelope.message.message_stub_type = Some(proto::web_message_info::StubType::Ciphertext as i32);
    envelope.message.message_stub_parameters = vec![error];
}

include!("messages_merge.rs");

#[cfg(test)]
mod bot_chat_tests {
    use super::*;

    fn stanza(from: &str, recipient: &str) -> BinaryNode {
        BinaryNode::new("message")
            .attr("id", "PROMPT")
            .attr("from", from)
            .attr("recipient", recipient)
            .attr("t", "1798329205")
            .attr("type", "text")
    }
    fn chat(envelope: &Envelope) -> &str {
        envelope
            .message
            .key
            .as_ref()
            .unwrap()
            .remote_jid
            .as_deref()
            .unwrap()
    }
    const ME: &str = "41766862431:2@s.whatsapp.net";
    const ME_LID: &str = "104596261339233:2@lid";
    const BOT: &str = "867051314767696@bot";

    /// Upstream master (ddf6a96b): our phone's copy of what we sent Meta AI
    /// belongs to the bot's chat, so the reply finds its parent there.
    #[test]
    fn our_copy_of_a_message_to_a_bot_belongs_to_the_bots_chat() {
        let node = stanza("104596261339233:0@lid", BOT);
        let envelope = decode_node_with(&node, ME, ME_LID, true).unwrap();
        assert_eq!(chat(&envelope), BOT);
        assert!(envelope.message.key.as_ref().unwrap().from_me.unwrap());
        // 7.3.1, and this crate with the flag off: our own chat.
        let envelope = decode_node(&node, ME, ME_LID).unwrap();
        assert_eq!(chat(&envelope), "104596261339233:0@lid");
    }

    /// Someone else naming a bot as recipient (a Meta AI trigger) still
    /// stays in their chat, and is not refused.
    #[test]
    fn a_contacts_message_naming_a_bot_stays_in_their_chat() {
        let node = stanza("800:3@lid", BOT);
        let envelope = decode_node_with(&node, ME, ME_LID, true).unwrap();
        assert_eq!(chat(&envelope), "800:3@lid");
        assert!(!envelope.message.key.as_ref().unwrap().from_me.unwrap());
    }
}

#[cfg(test)]
mod key_device_tests {
    use super::*;

    const ME_ID: &str = "5511999999999@s.whatsapp.net";
    const ME_LID: &str = "111111111111111@lid";
    const PEER_ID: &str = "5511888888888@s.whatsapp.net";
    const GROUP_ID: &str = "120363000000000000@g.us";

    fn device(attrs: &[(&str, &str)]) -> Option<u16> {
        let mut node = BinaryNode::new("message")
            .attr("id", "FD")
            .attr("t", "1700000000");
        for (name, value) in attrs {
            node = node.attr(*name, *value);
        }
        let bot = attrs
            .iter()
            .any(|(n, v)| *n == "from" && v.ends_with("@bot"));
        let envelope = if bot {
            decode_bot_node(&node, ME_ID, ME_LID)
        } else {
            decode_node(&node, ME_ID, ME_LID)
        }
        .unwrap();
        envelope.key_metadata.device
    }

    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], Option<u16>);

    /// Upstream master #3615's table (`decode-wa-message.test.ts`, `key.device`).
    #[test]
    fn names_the_device_that_sent_it() {
        use crate::jid::device_id::{COEXISTENCE, PRIMARY};
        let cases: &[Case] = &[
            (
                "our phone, direct",
                &[("from", ME_ID), ("recipient", PEER_ID)],
                Some(PRIMARY),
            ),
            (
                "our phone, group",
                &[("from", GROUP_ID), ("participant", ME_LID)],
                Some(0),
            ),
            (
                "our phone, status",
                &[("from", "status@broadcast"), ("participant", ME_ID)],
                Some(0),
            ),
            (
                "a linked device of ours",
                &[
                    ("from", "111111111111111:34@lid"),
                    ("recipient", "222222222222222@lid"),
                ],
                Some(34),
            ),
            ("someone's phone", &[("from", PEER_ID)], Some(0)),
            (
                "someone's linked device",
                &[
                    ("from", GROUP_ID),
                    ("participant", "5511888888888:7@s.whatsapp.net"),
                ],
                Some(7),
            ),
            (
                "a business on the platform",
                &[
                    ("from", GROUP_ID),
                    ("participant", "5511888888888:99@hosted"),
                ],
                Some(COEXISTENCE),
            ),
            (
                "a channel",
                &[("from", "120363000000000000@newsletter")],
                None,
            ),
            ("a bot", &[("from", "867051314767696@bot")], None),
            (
                "a bot with a phone number",
                &[("from", "13135550002@s.whatsapp.net")],
                None,
            ),
        ];
        for (name, attrs, expected) in cases {
            assert_eq!(device(attrs), *expected, "{name}");
        }
    }

    #[test]
    fn the_key_carries_it_and_reads_it_back() {
        let metadata = KeyMetadata {
            device: Some(0),
            ..Default::default()
        };
        let mut key = serde_json::json!({"id": "A"});
        metadata.apply(&mut key);
        assert_eq!(key["device"], 0);
        assert_eq!(KeyMetadata::from_key(&key), Some(metadata.clone()));
        assert_eq!(metadata.without_device().device, None);
        let old: KeyMetadata =
            serde_json::from_value(serde_json::json!({"addressingMode": "pn"})).unwrap();
        assert_eq!(old.device, None);
    }
}
