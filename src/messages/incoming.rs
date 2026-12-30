//! Incoming message cleanup and receive policy, independent of socket I/O.
use super::{Envelope, Error, generation};
use crate::{binary::BinaryNode, jid, proto, receipts};
pub const NO_MESSAGE: &str = "Message absent from node";
/// The `<unavailable>` type of a "Restricted chat" message, and the second stub
/// parameter of its placeholder.
pub const SENDER_DROP: &str = "sender_drop";
pub const MISSING_KEYS: &str = "Key used already or never filled";
/// The stub parameter of a handshake (`pkmsg`) whose one-time pre-key is
/// gone, with `Config::retry_missing_pre_key`: upstream 7.3.1's libsignal
/// text for `MISSING_PRE_KEY`, which gets a retry receipt as upstream's
/// does. Without the switch such a handshake is stubbed with
/// [`MISSING_KEYS`] and NACKed 487, as before.
pub const MISSING_PRE_KEY: &str = "decryptPreKey failed: unknown prekey";
/// The stub parameter of a stanza that needed status sessions the decryptor
/// doesn't have (upstream 7.3.1's `UNSUPPORTED_STATUS_SESSION_ERROR_TEXT`).
pub const UNSUPPORTED_STATUS_SESSION: &str = "Signal repository does not support status sessions";
/// The second stub parameter of a hosted account's message the phone can't send.
pub const HOSTED: &str = "hosted";
/// Upstream 7.2.3 (#3142): `<unavailable>` messages the phone is never asked for.
pub fn excluded_placeholder(node: &BinaryNode) -> bool {
    excluded_unavailable_type(node).is_some()
}
/// The reason WhatsApp withholds an `<unavailable>` message from linked
/// devices, which the phone never answers a resend for: its listed type,
/// `hosted` for a hosted account, or `bot_unavailable_fanout` for a stanza
/// with a `<bot>` child (upstream master #3271, `getExcludedUnavailableType`,
/// WAWebUnavailableFanoutPlaceholderType).
pub fn excluded_unavailable_type(node: &BinaryNode) -> Option<&str> {
    let unavailable = node.child("unavailable")?;
    if let Some(kind) = unavailable.attrs.get("type").filter(|t| {
        matches!(
            t.as_str(),
            "sender_drop"
                | "acp_unavailable_fanout"
                | "bot_unavailable_fanout"
                | "hosted"
                | "hosted_unavailable_fanout"
                | "view_once_unavailable_fanout"
                | "view_once"
        )
    }) {
        return Some(kind);
    }
    if unavailable.attrs.get("hosted").is_some_and(|h| h == "true") {
        return Some(HOSTED);
    }
    node.child("bot").map(|_| "bot_unavailable_fanout")
}
/// [`Plan::Withheld`] for a message without content that WhatsApp withholds
/// from linked devices, the plan of `Config::report_withheld_messages`
/// (upstream master #3271); `None` for every other stanza.
pub fn withheld_plan(envelope: &Envelope, node: &BinaryNode) -> Option<Plan> {
    let msg = &envelope.message;
    if msg.message_stub_type != Some(proto::web_message_info::StubType::Ciphertext as i32)
        || msg.message_stub_parameters.first().map(String::as_str) != Some(NO_MESSAGE)
        || envelope.category.as_deref() == Some("peer")
    {
        return None;
    }
    let reason = excluded_unavailable_type(node)?;
    Some(Plan::Withheld {
        view_once: matches!(reason, "view_once_unavailable_fanout" | "view_once"),
        reason: reason.into(),
    })
}
/// More than 14 days old; a message without a timestamp is not (upstream 7.2.3).
pub fn placeholder_too_old(timestamp: u64, now: u64) -> bool {
    timestamp > 0 && now as i128 - timestamp as i128 > 14 * 86400
}
/// Whether a retry receipt also asks the phone for the message: only the first,
/// and not for messages it can't send or over 14 days old (upstream 7.2.3, #3142).
pub fn retry_asks_phone(count: u64, node: &BinaryNode, timestamp: u64, now: u64) -> bool {
    count == 1 && !excluded_placeholder(node) && !placeholder_too_old(timestamp, now)
}
#[derive(Debug, Clone, PartialEq)]
pub enum Plan {
    Drop {
        nack: Option<u32>,
    },
    Placeholder,
    /// A "Restricted chat" message (`<unavailable type="sender_drop">`), kept
    /// off linked devices: upserted as a stub that names the reason, without
    /// asking the phone, which never answers (upstream 7.2.2, #3127). Messages
    /// of hosted accounts (`hosted="true"`) are the same, with "hosted"
    /// (upstream 7.2.3, #3142).
    SenderDrop(&'static str),
    /// With `Config::report_withheld_messages` (upstream master #3271):
    /// any message WhatsApp keeps off linked devices (see
    /// [`excluded_unavailable_type`]) is upserted as a stub naming the
    /// reason, acked without asking the phone; a view-once one also has
    /// `is_view_once`.
    Withheld {
        reason: String,
        view_once: bool,
    },
    /// A message upstream master #3271 adds to the withheld kinds
    /// (`acp_unavailable_fanout`, or an `<unavailable>` with a `<bot>`
    /// child), without `Config::report_withheld_messages`: upserted with its
    /// "absent" stub as 7.3.1 does, and acked without asking the phone,
    /// which never answers for it.
    Stub,
    Retry,
    Newsletter,
    Delivery {
        kind: Option<receipts::Type>,
        participant: Option<String>,
        history: bool,
    },
}
/// Choose source acknowledgements/retries after decryption, before cleanup.
/// A Meta AI reply (`<enc type="msmsg">`) is NACKed 495, as
/// [`plan_with`] does for one that was not decrypted.
pub fn plan(envelope: &Envelope, node: &BinaryNode, active: bool, now: u64) -> Plan {
    plan_with(envelope, node, active, now, false)
}
/// [`plan`], told whether a Meta AI reply (`<enc type="msmsg">`) was
/// decrypted (`Config::decrypt_addons`). Only one that was not is NACKed 495
/// (upstream's `MissingMessageSecret`); a decrypted one gets the delivery
/// receipt of any other message, inactive when active receipts are off, as
/// 7.3.1's `handleBotMessage` sends it. `bot_decrypted` means nothing for
/// other stanzas.
pub fn plan_with(
    envelope: &Envelope,
    node: &BinaryNode,
    active: bool,
    now: u64,
    bot_decrypted: bool,
) -> Plan {
    plan_statuses(envelope, node, active, now, bot_decrypted, false)
}
/// [`plan_with`]; with `status_stanzas` (`Config::status_stanzas`), an
/// undecryptable group status (`statusKind` group or `isGroupStatus`) older
/// than 24 hours is acked without a retry, as a personal status is
/// (upstream 7.3.1). A stanza that needed status sessions the decryptor
/// doesn't have is NACKed 488 and not delivered, as upstream does.
pub(crate) fn plan_statuses(
    envelope: &Envelope,
    node: &BinaryNode,
    active: bool,
    now: u64,
    bot_decrypted: bool,
    status_stanzas: bool,
) -> Plan {
    let ciphertext = envelope.message.message_stub_type
        == Some(proto::web_message_info::StubType::Ciphertext as i32);
    if ciphertext
        && envelope
            .message
            .message_stub_parameters
            .first()
            .map(String::as_str)
            == Some(UNSUPPORTED_STATUS_SESSION)
    {
        tracing::warn!(
            msg_id = ?envelope.message.key.as_ref().and_then(|k| k.id.as_deref()),
            "status session unsupported by configured repository"
        );
        return Plan::Drop { nack: Some(488) };
    }
    if !bot_decrypted
        && node
            .child("enc")
            .is_some_and(|n| n.attrs.get("type").is_some_and(|t| t == "msmsg"))
    {
        return Plan::Drop { nack: Some(495) };
    }
    let msg = &envelope.message;
    let key = msg.key.as_ref();
    let remote = key.and_then(|k| k.remote_jid.as_deref()).unwrap_or("");
    let peer = envelope.category.as_deref() == Some("peer");
    if msg.message_stub_type == Some(proto::web_message_info::StubType::Ciphertext as i32) && !peer
    {
        let reason = msg.message_stub_parameters.first().map(String::as_str);
        if reason == Some(MISSING_KEYS) {
            return Plan::Drop { nack: Some(487) };
        }
        let age = now as i128 - i128::from(msg.message_timestamp.unwrap_or(0));
        if reason == Some(NO_MESSAGE) {
            let unavailable = node.child("unavailable");
            if unavailable.is_some_and(|n| n.attrs.get("hosted").is_some_and(|h| h == "true")) {
                return Plan::SenderDrop(HOSTED);
            }
            let unavailable = unavailable.and_then(|n| n.attrs.get("type"));
            if unavailable.is_some_and(|kind| kind == SENDER_DROP) {
                return Plan::SenderDrop(SENDER_DROP);
            }
            // 7.3.1 read `type="hosted"` as a hosted account too.
            if unavailable.is_some_and(|kind| kind == HOSTED) {
                return Plan::SenderDrop(HOSTED);
            }
            if excluded_placeholder(node)
                && !unavailable.is_some_and(|kind| {
                    matches!(
                        kind.as_str(),
                        "bot_unavailable_fanout"
                            | "hosted_unavailable_fanout"
                            | "view_once_unavailable_fanout"
                            | "view_once"
                    )
                })
            {
                return Plan::Stub;
            }
            let id = key.and_then(|k| k.id.as_deref());
            if excluded_placeholder(node) {
                tracing::debug!(
                    msg_id = id,
                    unavailable_type = unavailable.map(String::as_str),
                    "skipping placeholder resend for excluded unavailable type"
                );
                return Plan::Drop { nack: None };
            }
            if placeholder_too_old(msg.message_timestamp.unwrap_or(0), now) {
                tracing::debug!(
                    msg_id = id,
                    message_age = age as i64,
                    "skipping placeholder resend for old message"
                );
                return Plan::Drop { nack: None };
            }
            return Plan::Placeholder;
        }
        let group_status = status_stanzas
            && (envelope.status.status_kind == Some(super::status::StatusKind::Group)
                || envelope.status.is_group_status);
        if (remote == "status@broadcast" || group_status) && age > 86400 {
            return Plan::Drop { nack: None };
        }
        return Plan::Retry;
    }
    if remote.ends_with("@newsletter") {
        return Plan::Newsletter;
    }
    let from_me = key.and_then(|k| k.from_me) == Some(true);
    // Upstream 7.2.3 (#3140, WAWebSendDeliveryReceiptJob): a 1:1 sender receipt
    // goes to the sending device, with the chat as `recipient`.
    let participant = if !peer && from_me && is_one_to_one(remote) {
        Some(envelope.author.clone())
    } else {
        key.and_then(|k| k.participant.clone())
    };
    let kind = if peer {
        Some(receipts::Type::PeerMessage)
    } else if from_me {
        Some(receipts::Type::Sender)
    } else if !active {
        Some(receipts::Type::Inactive)
    } else {
        None
    };
    let history = crate::relay::normalize(msg.message.as_ref())
        .and_then(|m| m.protocol_message.as_deref())
        .and_then(|p| p.history_sync_notification.as_ref())
        .is_some();
    Plan::Delivery {
        kind,
        participant,
        history,
    }
}
pub(crate) fn clean_jid(value: Option<&str>) -> String {
    if let Some(j) = value.and_then(jid::Jid::parse)
        && matches!(j.server.as_str(), "hosted" | "hosted.lid")
    {
        return format!(
            "{}@{}",
            j.user,
            if j.server == "hosted" {
                "s.whatsapp.net"
            } else {
                "lid"
            }
        );
    }
    value.map(jid::normalized_user).unwrap_or_default()
}
/// Normalize received addresses and reaction/poll targets to our perspective.
pub fn clean(message: &mut proto::WebMessageInfo, me: &str, lid: &str) -> Result<(), Error> {
    clean_inner(message, me, lid, false)
}
/// [`clean`], and also the parent key of an encrypted reaction or comment,
/// an encrypted event response or a secret-encrypted edit, as upstream
/// 7.3.1's `cleanMessage` does (`Config::decrypt_addons`). Only the first of
/// those keys present is moved; a missing one is no error.
pub fn clean_with_addons(
    message: &mut proto::WebMessageInfo,
    me: &str,
    lid: &str,
) -> Result<(), Error> {
    clean_inner(message, me, lid, true)
}
fn clean_inner(
    message: &mut proto::WebMessageInfo,
    me: &str,
    lid: &str,
    addons: bool,
) -> Result<(), Error> {
    let key = message
        .key
        .as_mut()
        .ok_or(Error::Envelope("missing received key"))?;
    key.remote_jid = Some(clean_jid(key.remote_jid.as_deref()));
    key.participant = Some(clean_jid(key.participant.as_deref()));
    let from_me = key.from_me == Some(true);
    let remote = key.remote_jid.clone();
    let participant = key.participant.clone();
    if let Some(content) = message
        .message
        .as_mut()
        .and_then(|m| generation::normalize_mut(m))
    {
        let normalize_key = |target: &mut proto::MessageKey| {
            if !from_me {
                let sender = target
                    .participant
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or(target.remote_jid.as_deref())
                    .unwrap_or("");
                target.from_me = Some(
                    target.from_me != Some(true)
                        && (jid::are_same_user(sender, me) || jid::are_same_user(sender, lid)),
                );
                target.remote_jid = remote.clone();
                if target.participant.as_deref().is_none_or(|s| s.is_empty()) {
                    target.participant = participant.clone();
                }
            }
        };
        // Upstream reads a missing key only for someone else's message (and
        // throws); the flag-off path keeps refusing it for our own too.
        let strict = !addons || !from_me;
        if let Some(reaction) = content.reaction_message.as_mut() {
            match reaction.key.as_mut() {
                Some(key) => normalize_key(key),
                None if strict => return Err(Error::Envelope("missing reaction key")),
                None => {}
            }
        }
        if let Some(poll) = content.poll_update_message.as_mut() {
            match poll.poll_creation_message_key.as_mut() {
                Some(key) => normalize_key(key),
                None if strict => return Err(Error::Envelope("missing poll key")),
                None => {}
            }
        }
        // Upstream: the other message-secret add-ons carry their parent key
        // from the sender's perspective too.
        if addons {
            let target = if content
                .enc_reaction_message
                .as_ref()
                .is_some_and(|m| m.target_message_key.is_some())
            {
                content
                    .enc_reaction_message
                    .as_mut()
                    .and_then(|m| m.target_message_key.as_mut())
            } else if content
                .enc_comment_message
                .as_ref()
                .is_some_and(|m| m.target_message_key.is_some())
            {
                content
                    .enc_comment_message
                    .as_mut()
                    .and_then(|m| m.target_message_key.as_mut())
            } else if content
                .enc_event_response_message
                .as_ref()
                .is_some_and(|m| m.event_creation_message_key.is_some())
            {
                content
                    .enc_event_response_message
                    .as_mut()
                    .and_then(|m| m.event_creation_message_key.as_mut())
            } else {
                content
                    .secret_encrypted_message
                    .as_mut()
                    .and_then(|m| m.target_message_key.as_mut())
            };
            if let Some(target) = target {
                normalize_key(target);
            }
        }
    }
    Ok(())
}
pub fn chat_id(key: &proto::MessageKey) -> Result<&str, Error> {
    let remote = key
        .remote_jid
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or(Error::Envelope("missing chat JID"))?;
    if remote.ends_with("@broadcast") && remote != "status@broadcast" && key.from_me != Some(true) {
        return key
            .participant
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or(Error::Envelope("missing broadcast participant"));
    }
    Ok(remote)
}
pub fn is_real(message: &proto::WebMessageInfo) -> bool {
    let content = crate::relay::normalize(message.message.as_ref());
    generation::content_type(content).is_some()
        && content.is_some_and(|m| {
            m.protocol_message.is_none()
                && m.reaction_message.is_none()
                && m.poll_update_message.is_none()
        })
}
pub fn increments_unread(message: &proto::WebMessageInfo) -> bool {
    message.key.as_ref().and_then(|k| k.from_me) != Some(true)
        && message.message_stub_type.unwrap_or(0) == 0
}

#[derive(Debug, Clone, PartialEq)]
pub struct StubUpdate {
    pub key: proto::MessageKey,
    pub parameters: Vec<String>,
}

/// A 1:1 chat as upstream's isPnUser || isLidUser || isHostedPnUser || isHostedLidUser.
pub(crate) fn is_one_to_one(jid: &str) -> bool {
    ["@s.whatsapp.net", "@lid", "@hosted", "@hosted.lid"]
        .iter()
        .any(|server| jid.ends_with(server))
}
