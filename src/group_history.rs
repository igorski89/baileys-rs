//! Group message history bundles (upstream 7.3.1's
//! `Utils/group-history.ts`, #3033 with 5c3310b1). When someone adds us to a
//! group, a member's phone may send a `messageHistoryBundle`: an encrypted
//! `group-history` download holding the group's recent messages. This module
//! checks a bundle, decodes its zlib-compressed `GroupHistory` plaintext and
//! turns it into messages of the group as WA Web's
//! WAWebGroupHistoryBundleProcessor does. Downloading and emitting are in
//! `socket/group_history.rs`. The sending half (track 12: selecting,
//! encoding and reporting tokens) is in `send`, re-exported here.
use crate::proto;
use prost::Message as _;

mod send;
pub use send::*;

/// Mimetype of the encrypted bundle (WAWebMessageHistoryValidation).
pub const MIMETYPE: &str = "application/protobuf";
/// ABProp `group_history_messages_time_limit_receiver_enforcement_secs`:
/// receivers drop a message with `t + 2 * limit < now`.
pub const RECEIVER_TIME_LIMIT_SECONDS: u64 = 45 * 24 * 60 * 60;
/// ABProp `group_history_bundle_time_limit_receiver_enforcement_secs`: a
/// bundle is only imported within 14 days of being sent.
pub const BUNDLE_TIME_LIMIT_SECONDS: u64 = 14 * 24 * 60 * 60;
/// Largest encrypted bundle a receiver downloads (upstream's own bound).
pub const MAX_DOWNLOAD_BYTES: u64 = 16 * 1024 * 1024;
/// Most records (messages, lists, list entries, comments, pins, theme) one
/// bundle may hold.
pub const MAX_RECORDS: usize = 5_000;
/// Largest inflated bundle a receiver decodes.
pub const MAX_INFLATED_BYTES: usize = 64 * 1024 * 1024;
/// `MessageAssociation.AssociationType.POLL_ADD_OPTION`.
const POLL_ADD_OPTION_ASSOCIATION: u64 = 20;

/// Why a bundle can't be used, with upstream's Boom status and message.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Upstream's 400: an invalid bundle, message or protobuf.
    #[error("{0}")]
    Invalid(String),
    /// Upstream's 403.
    #[error("{0}")]
    Forbidden(&'static str),
    /// Upstream's 410.
    #[error("{0}")]
    Expired(&'static str),
    /// Upstream's 413.
    #[error("{0}")]
    TooLarge(&'static str),
    /// Upstream's 409 when sending: a bundled message expired while the
    /// bundle was built.
    #[error("{0}")]
    Conflict(&'static str),
    /// Upstream's 409 when sending: these receivers left the group before
    /// the bundle went out (Boom's `data.receivers`).
    #[error("some receivers are no longer participants of the group")]
    Departed(Vec<String>),
    /// Upstream's 500 when sending: none of these receivers' devices could
    /// be encrypted for (Boom's `data.receivers`).
    #[error("could not encrypt the message for every receiver")]
    Undelivered(Vec<String>),
    /// Upstream's 502 when sending.
    #[error("group history upload returned no direct path")]
    NoDirectPath,
    /// A bundled message that does not decode (protobufjs' own error upstream).
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    /// zlib's own error upstream.
    #[error(transparent)]
    Inflate(crate::history::Error),
}
impl Error {
    /// Upstream's Boom status, where it has one.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Invalid(_) => Some(400),
            Self::Forbidden(_) => Some(403),
            Self::Expired(_) => Some(410),
            Self::TooLarge(_) => Some(413),
            Self::Conflict(_) | Self::Departed(_) => Some(409),
            Self::Undelivered(_) => Some(500),
            Self::NoDirectPath => Some(502),
            Self::Protobuf(_) | Self::Inflate(_) => None,
        }
    }
}

/// One `UnCountedAssociatedMessageList` of a bundle.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AssociatedList {
    pub messages: Vec<proto::WebMessageInfo>,
    pub parent: Option<proto::MessageKey>,
    pub association_type: Option<u64>,
}
/// The plaintext of a bundle, `GroupHistory` in WAWebProtobufsGroupHistory.pb
/// (not in the schema, so decoded by hand). A bundled message's
/// `pollAddOptionMessage` (Message field 121) is in our schema and stays in
/// its message.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GroupHistory {
    /// Messages in the time window, newest first.
    pub messages: Vec<proto::WebMessageInfo>,
    pub lists: Vec<AssociatedList>,
    pub comments: Vec<proto::WebMessageInfo>,
    /// Pinned messages older than the window.
    pub pins: Vec<proto::WebMessageInfo>,
    pub theme: Option<proto::WebMessageInfo>,
}

enum Value<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}
/// Upstream's `readFields` (`Utils/proto-wire.ts`): varint and
/// length-delimited fields; fixed-width ones are skipped, groups refused.
fn read_fields(mut buf: &[u8]) -> impl Iterator<Item = Result<(u64, Value<'_>), Error>> {
    fn varint(buf: &mut &[u8]) -> Result<u64, Error> {
        let mut result = 0u64;
        let mut shift = 0;
        loop {
            let Some((&byte, rest)) = buf.split_first() else {
                return Err(Error::Invalid("truncated varint in protobuf data".into()));
            };
            *buf = rest;
            if shift == 63 && byte > 1 {
                return Err(Error::Invalid("invalid varint in protobuf data".into()));
            }
            result |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
        }
    }
    fn take<'a>(buf: &mut &'a [u8], length: u64) -> Result<&'a [u8], Error> {
        let length = usize::try_from(length)
            .ok()
            .filter(|l| *l <= buf.len())
            .ok_or_else(|| Error::Invalid("truncated field in protobuf data".into()))?;
        let (head, rest) = buf.split_at(length);
        *buf = rest;
        Ok(head)
    }
    let mut failed = false;
    std::iter::from_fn(move || {
        loop {
            if failed || buf.is_empty() {
                return None;
            }
            let result = (|| {
                let key = varint(&mut buf)?;
                let field = key / 8;
                if field == 0 || key > 0xffff_ffff {
                    return Err(Error::Invalid("invalid field tag in protobuf data".into()));
                }
                Ok(match key % 8 {
                    0 => Some((field, Value::Varint(varint(&mut buf)?))),
                    1 => {
                        take(&mut buf, 8)?;
                        None
                    }
                    2 => {
                        let length = varint(&mut buf)?;
                        Some((field, Value::Bytes(take(&mut buf, length)?)))
                    }
                    5 => {
                        take(&mut buf, 4)?;
                        None
                    }
                    other => {
                        return Err(Error::Invalid(format!(
                            "unsupported wire type {other} in protobuf data"
                        )));
                    }
                })
            })();
            match result {
                Ok(Some(field)) => return Some(Ok(field)),
                Ok(None) => continue,
                Err(error) => {
                    failed = true;
                    return Some(Err(error));
                }
            }
        }
    })
}

/// Upstream's `decodeGroupHistory`: a `GroupHistory` after decompression.
/// Unknown fields and fields of another wire type are skipped; more than
/// [`MAX_RECORDS`] records is a 413.
pub fn decode(bytes: &[u8]) -> Result<GroupHistory, Error> {
    let mut history = GroupHistory::default();
    let mut records = 0;
    let mut count = || {
        records += 1;
        if records > MAX_RECORDS {
            return Err(Error::TooLarge("group history bundle has too many records"));
        }
        Ok(())
    };
    let message = |bytes: &[u8]| proto::WebMessageInfo::decode(bytes).map_err(Error::from);
    for field in read_fields(bytes) {
        let (field, Value::Bytes(value)) = field? else {
            continue;
        };
        if (1..=5).contains(&field) {
            count()?;
        }
        match field {
            1 => history.messages.push(message(value)?),
            2 => {
                let mut list = AssociatedList::default();
                for inner in read_fields(value) {
                    match inner? {
                        (1, Value::Bytes(bytes)) => {
                            count()?;
                            list.messages.push(message(bytes)?);
                        }
                        (2, Value::Bytes(bytes)) => {
                            list.parent = Some(proto::MessageKey::decode(bytes)?);
                        }
                        (3, Value::Varint(v)) => list.association_type = Some(v),
                        _ => {}
                    }
                }
                history.lists.push(list);
            }
            3 => history.comments.push(message(value)?),
            4 => history.pins.push(message(value)?),
            5 => history.theme = Some(message(value)?),
            _ => {}
        }
    }
    Ok(history)
}

/// Upstream's `decompressGroupHistory`: zlib (RFC 1950), at most `max` bytes
/// out (a 413 past it); [`MAX_INFLATED_BYTES`] for a received bundle.
pub fn decompress(bytes: &[u8], max: usize) -> Result<Vec<u8>, Error> {
    crate::history::inflate_limited(bytes, max).map_err(|error| match error {
        crate::history::Error::TooLarge => {
            Error::TooLarge("group history bundle inflates beyond the size limit")
        }
        other => Error::Inflate(other),
    })
}

/// Upstream's `validateMessageHistoryBundle` (WAWebMessageHistoryValidation).
pub fn validate_bundle(bundle: &proto::message::MessageHistoryBundle) -> Result<(), Error> {
    let fail = |reason: &str| {
        Err(Error::Invalid(format!(
            "invalid message history bundle: {reason}"
        )))
    };
    let length = |v: &Option<Vec<u8>>| v.as_ref().map(Vec::len);
    if bundle.mimetype.as_deref() != Some(MIMETYPE) {
        return fail("mimetype");
    }
    if length(&bundle.file_sha256) != Some(32) {
        return fail("fileSha256");
    }
    if length(&bundle.media_key) != Some(32) {
        return fail("mediaKey");
    }
    if length(&bundle.file_enc_sha256) != Some(32) {
        return fail("fileEncSha256");
    }
    validate_metadata(bundle.message_history_metadata.as_ref())
}
/// Upstream's `validateMessageHistoryMetadata`, shared by bundles and notices.
/// Field 2 is `oldestMessageTimestampInWindow` upstream.
pub fn validate_metadata(
    metadata: Option<&proto::message::MessageHistoryMetadata>,
) -> Result<(), Error> {
    let fail = |reason: &str| Err(Error::Invalid(format!("invalid message history: {reason}")));
    let Some(metadata) = metadata else {
        return fail("missing metadata");
    };
    if metadata.history_receivers.is_empty() {
        return fail("no historyReceivers");
    }
    if metadata.oldest_message_timestamp.is_none() {
        return fail("missing oldest message timestamp");
    }
    if metadata.message_count.is_none_or(|count| count <= 0) {
        return fail("messageCount must be positive");
    }
    Ok(())
}

/// A phone number, a LID and a group can have the same digits, which
/// `are_same_user` does not tell apart (5c3310b1, GHSA-jh5r-fcvq-7393).
fn address_kind(jid: &str) -> Option<String> {
    if jid.ends_with("@s.whatsapp.net") || jid.ends_with("@hosted") || jid.ends_with("@c.us") {
        return Some("pn".into());
    }
    if jid.ends_with("@lid") || jid.ends_with("@hosted.lid") {
        return Some("lid".into());
    }
    crate::jid::Jid::parse(jid).map(|j| j.server)
}
fn is_same_account(a: &str, b: &str) -> bool {
    crate::jid::are_same_user(a, b) && address_kind(a) == address_kind(b)
}
/// Upstream's `isGroupHistoryReceiver`: whether one of our ids (`creds.me.id`,
/// `creds.me.lid`) is among the bundle's `historyReceivers`, as the same kind
/// of address.
pub fn is_receiver(
    metadata: Option<&proto::message::MessageHistoryMetadata>,
    me: &[Option<&str>],
) -> bool {
    metadata.is_some_and(|metadata| {
        metadata.history_receivers.iter().any(|receiver| {
            me.iter()
                .flatten()
                .any(|me| !me.is_empty() && is_same_account(receiver, me))
        })
    })
}

/// Upstream's `isExpiredDisappearingMessage`: the timer comes from the
/// message info or, failing that, from the content's context info, counted
/// from `ephemeralStartTimestamp` or the message time. A message kept for
/// everyone never expires.
pub fn is_expired_disappearing(message: &proto::WebMessageInfo, now: u64) -> bool {
    if message.keep_in_chat.as_ref().and_then(|k| k.keep_type)
        == Some(proto::KeepType::KeepForAll as i32)
    {
        return false;
    }
    let duration = message
        .ephemeral_duration
        .filter(|d| *d != 0)
        .map(u64::from)
        .or_else(|| crate::messages::secrets::ephemeral_expiration(message.message.as_ref()));
    let start = message
        .ephemeral_start_timestamp
        .filter(|t| *t != 0)
        .or(message.message_timestamp.filter(|t| *t != 0));
    match (duration, start) {
        (Some(duration), Some(start)) => start.saturating_add(duration) <= now,
        _ => false,
    }
}

fn nonempty(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|s| !s.is_empty())
}
/// `normalizeMessageContent`, mutable (`relay::normalize`'s wrappers). A
/// wrapper without a message leaves no content, as upstream's.
fn normalize_mut(message: &mut proto::Message) -> Option<&mut proto::Message> {
    let mut message = message;
    for _ in 0..5 {
        let index = [
            message.ephemeral_message.is_some(),
            message.view_once_message.is_some(),
            message.document_with_caption_message.is_some(),
            message.view_once_message_v2.is_some(),
            message.view_once_message_v2_extension.is_some(),
            message.edited_message.is_some(),
            message.associated_child_message.is_some(),
            message.poll_creation_option_image_message.is_some(),
            message.group_status_message.is_some(),
            message.group_status_message_v2.is_some(),
            message.audio_sticker_message.is_some(),
        ]
        .into_iter()
        .position(|present| present);
        let Some(index) = index else {
            break;
        };
        let wrapper = match index {
            0 => &mut message.ephemeral_message,
            1 => &mut message.view_once_message,
            2 => &mut message.document_with_caption_message,
            3 => &mut message.view_once_message_v2,
            4 => &mut message.view_once_message_v2_extension,
            5 => &mut message.edited_message,
            6 => &mut message.associated_child_message,
            7 => &mut message.poll_creation_option_image_message,
            8 => &mut message.group_status_message,
            9 => &mut message.group_status_message_v2,
            _ => &mut message.audio_sticker_message,
        };
        message = wrapper.as_mut()?.message.as_deref_mut()?;
    }
    Some(message)
}

/// Upstream's `processGroupHistoryBundle`: a decoded bundle as messages of
/// the group, the way WAWebGroupHistoryBundleProcessor reads it.
/// - The chat is always the bundle's group.
/// - A message the bundle's sender sent (`fromMe` in the bundle) gets the
///   sender as participant; others keep theirs and are `fromMe` when the
///   participant is us.
/// - Expired disappearing messages, and messages without a time or older than
///   twice the receiver window, are dropped; pins and the theme have no age
///   check.
/// - Keys inside messages (association parents, poll add-option polls,
///   comment parents, votes, reactions, event responses, pins, and the targets
///   of votes and event responses) are rewritten from the sender's view to
///   ours.
/// - Each message gets `groupHistoryIndividualMessageInfo.bundleMessageKey`.
///
/// Messages, out-of-window pins, comments, the theme and the entries of poll
/// add-option lists are returned, newest first.
pub fn process(
    bundle_key: &proto::MessageKey,
    bundle_participant: Option<&str>,
    history: GroupHistory,
    me: &str,
    me_lid: Option<&str>,
    now: u64,
) -> Result<Vec<proto::WebMessageInfo>, Error> {
    let group = nonempty(&bundle_key.remote_jid)
        .filter(|jid| jid.ends_with("@g.us"))
        .ok_or_else(|| Error::Invalid("group history bundle is not from a group".into()))?
        .to_owned();
    let sender = nonempty(&bundle_key.participant)
        .or(bundle_participant.filter(|p| !p.is_empty()))
        .ok_or_else(|| Error::Invalid("group history bundle has no sender".into()))?
        .to_owned();
    let bundle_message_key = proto::MessageKey {
        remote_jid: Some(group.clone()),
        from_me: Some(bundle_key.from_me.unwrap_or(false)),
        id: bundle_key.id.clone(),
        participant: Some(sender.clone()),
    };
    let me_lid = me_lid.filter(|l| !l.is_empty());
    let is_me = |jid: &str| {
        crate::jid::are_same_user(jid, me)
            || me_lid.is_some_and(|l| crate::jid::are_same_user(jid, l))
    };
    let translate = |key: &proto::MessageKey, participant: Option<&str>| {
        let id = nonempty(&key.id)?;
        let (from_me, participant) = if key.from_me == Some(true) {
            (false, sender.as_str())
        } else {
            let participant = participant?;
            (is_me(participant), participant)
        };
        Some(proto::MessageKey {
            remote_jid: Some(group.clone()),
            from_me: Some(from_me),
            id: Some(id.to_owned()),
            participant: Some(participant.to_owned()),
        })
    };
    let embedded = |key: &mut proto::MessageKey| {
        if let Some(translated) = translate(key, nonempty(&key.participant)) {
            *key = translated;
        }
    };
    struct Record {
        message: proto::WebMessageInfo,
        skip_age_check: bool,
        list_parent: Option<proto::MessageKey>,
    }
    let plain = |skip_age_check| {
        move |message| Record {
            message,
            skip_age_check,
            list_parent: None,
        }
    };
    let GroupHistory {
        messages,
        lists,
        comments,
        pins,
        theme,
    } = history;
    let mut all: Vec<Record> = messages.into_iter().map(plain(false)).collect();
    all.extend(pins.into_iter().map(plain(true)));
    // WA Web does not read comments and the theme yet; upstream imports them
    // like the other messages.
    all.extend(comments.into_iter().map(plain(false)));
    all.extend(theme.into_iter().map(plain(true)));
    // Only the poll add-option lists of the associated lists are read.
    for list in lists {
        if list.association_type != Some(POLL_ADD_OPTION_ASSOCIATION) {
            continue;
        }
        for message in list.messages {
            if message
                .message
                .as_ref()
                .is_some_and(|m| m.poll_add_option_message.is_some())
            {
                all.push(Record {
                    message,
                    skip_age_check: false,
                    list_parent: list.parent.clone(),
                });
            }
        }
    }
    let mut seen = std::collections::HashSet::new();
    // Keys of the messages imported so far, by id.
    let mut imported: std::collections::HashMap<String, Vec<proto::MessageKey>> =
        Default::default();
    let mut result = vec![];
    for Record {
        mut message,
        skip_age_check,
        list_parent,
    } in all
    {
        let original = message.key.clone().unwrap_or_default();
        let Some(id) = nonempty(&original.id).map(str::to_owned) else {
            continue;
        };
        let sent_by_sender = original.from_me == Some(true);
        let (from_me, participant) = if sent_by_sender {
            (false, sender.clone())
        } else {
            let Some(participant) = nonempty(&original.participant)
                .or(nonempty(&message.participant))
                .map(str::to_owned)
            else {
                continue;
            };
            (is_me(&participant), participant)
        };
        if is_expired_disappearing(&message, now) {
            continue;
        }
        let t = message.message_timestamp.unwrap_or(0);
        if !skip_age_check && (t == 0 || t.saturating_add(2 * RECEIVER_TIME_LIMIT_SECONDS) < now) {
            continue;
        }
        if !seen.insert(format!("{id}:{participant}")) {
            continue;
        }
        // The bundle's sender is the author of its own messages.
        let author = participant.clone();
        if let Some(association) = message
            .message
            .as_mut()
            .and_then(|m| m.message_context_info.as_mut())
            .and_then(|c| c.message_association.as_mut())
            && let Some(parent) = association
                .parent_message_key
                .as_ref()
                .and_then(|parent| translate(parent, Some(&author)))
        {
            association.parent_message_key = Some(parent);
        }
        if let Some(add) = message
            .message
            .as_mut()
            .and_then(|m| m.poll_add_option_message.as_deref_mut())
            && let Some(raw) = add.poll_creation_message_key.as_ref()
        {
            // An id-only poll key refers to the poll the list hangs off,
            // which names the real author.
            let key = if nonempty(&raw.participant).is_some() || raw.from_me == Some(true) {
                translate(raw, nonempty(&raw.participant))
            } else if let Some(parent) = list_parent.as_ref().filter(|p| p.id == raw.id) {
                translate(parent, nonempty(&parent.participant).or(Some(&author)))
            } else {
                translate(raw, Some(&author))
            };
            if let Some(key) = key {
                add.poll_creation_message_key = Some(key);
            }
        }
        if let Some(metadata) = message.comment_metadata.as_mut()
            && let Some(raw) = metadata.comment_parent_key.as_ref()
        {
            let key = if nonempty(&raw.participant).is_some() || raw.from_me == Some(true) {
                translate(raw, nonempty(&raw.participant))
            } else {
                // An id-only parent is the bundled message with that id, when
                // exactly one has it.
                nonempty(&raw.id)
                    .and_then(|id| imported.get(id))
                    .filter(|keys| keys.len() == 1)
                    .map(|keys| keys[0].clone())
                    .or_else(|| translate(raw, Some(&author)))
            };
            if let Some(key) = key {
                metadata.comment_parent_key = Some(key);
            }
        }
        // Keys of votes, reactions, event responses and pins are relative to
        // the bundle's sender, as the message key is.
        for update in &mut message.poll_updates {
            if let Some(key) = update.poll_update_message_key.as_mut() {
                embedded(key);
            }
        }
        for reaction in &mut message.reactions {
            if let Some(key) = reaction.key.as_mut() {
                embedded(key);
            }
        }
        for response in &mut message.event_responses {
            if let Some(key) = response.event_response_message_key.as_mut() {
                embedded(key);
            }
        }
        if let Some(key) = message.pin_in_chat.as_mut().and_then(|p| p.key.as_mut()) {
            embedded(key);
        }
        // Targets inside the content too: imported messages skip the receive path.
        if let Some(content) = message.message.as_mut().and_then(normalize_mut) {
            if let Some(key) = content
                .poll_update_message
                .as_mut()
                .and_then(|m| m.poll_creation_message_key.as_mut())
            {
                embedded(key);
            }
            if let Some(key) = content
                .enc_event_response_message
                .as_mut()
                .and_then(|m| m.event_creation_message_key.as_mut())
            {
                embedded(key);
            }
        }
        let key = proto::MessageKey {
            remote_jid: Some(group.clone()),
            from_me: Some(from_me),
            id: Some(id.clone()),
            participant: Some(participant.clone()),
        };
        imported.entry(id).or_default().push(key.clone());
        message.key = Some(key);
        message.participant = Some(participant);
        message.status = Some(if from_me {
            proto::web_message_info::Status::ServerAck as i32
        } else {
            proto::web_message_info::Status::Read as i32
        });
        message.group_history_individual_message_info =
            Some(proto::GroupHistoryIndividualMessageInfo {
                bundle_message_key: Some(bundle_message_key.clone()),
                edited_after_received_as_history: Some(false),
            });
        result.push(message);
    }
    // Newest first, as messaging-history.set delivers messages (a stable sort).
    result.sort_by_key(|m| std::cmp::Reverse(m.message_timestamp.unwrap_or(0)));
    Ok(result)
}
