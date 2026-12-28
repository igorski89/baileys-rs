//! The sending half of upstream 7.3.1's `Utils/group-history.ts` (roadmap
//! track 12): which of the caller's messages WA Web would put in a bundle
//! (WAWebRetrieveMessagesForBundle, WAWebRetrieveOutOfWindowPinsForBundle),
//! the `GroupHistory` plaintext (`encodeGroupHistory`, zlib), and the
//! bundle's per-message reporting tokens
//! (WAWebGroupHistoryReportingTokenGenerator). Uploading and sending are in
//! `socket/group_history.rs` (`Socket::send_group_history`).
use super::{AssociatedList, Error, GroupHistory, MAX_INFLATED_BYTES, MAX_RECORDS};
use crate::{
    binary::{BinaryNode, NodeContent},
    jid,
    messages::status::StatusInfo,
    proto,
};
use prost::Message as _;

/// ABProp `group_history_message_count_limit`.
pub const MESSAGE_COUNT_LIMIT: usize = 100;
/// ABProp `group_history_messages_time_limit_secs`: senders only share the
/// last 30 days.
pub const TIME_LIMIT_SECONDS: u64 = 30 * 24 * 60 * 60;
/// ABProp `pinned_messages_m2_pin_max`: how many current pins WA Web looks at.
pub const PIN_LIMIT: usize = 1;
/// Version of the reporting tokens (ABProp `rt_sender_reporting_token_version`).
const REPORTING_TOKEN_VERSION: u32 = 2;
/// `MessageAssociation.AssociationType.POLL_ADD_OPTION`.
const POLL_ADD_OPTION_ASSOCIATION: u64 = 20;
/// Message field number of `pollAddOptionMessage`.
const POLL_ADD_OPTION_MESSAGE_FIELD: u64 = 121;
/// Bundles larger than this are not downloaded by receivers (upstream's
/// `GROUP_HISTORY_MAX_DOWNLOAD_BYTES`).
const MAX_DOWNLOAD_BYTES: usize = super::MAX_DOWNLOAD_BYTES as usize;

/// A message as the app stored it: upstream's `WAMessage`, the
/// `WebMessageInfo` with what Baileys adds to it. A poll option added to a
/// poll (upstream's separate `pollAddOption` property, which protococktail
/// can't hold) is the message's `pollAddOptionMessage` (field 121), as the
/// receiving half keeps it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StoredMessage {
    pub info: proto::WebMessageInfo,
    /// `statusKind` and `isGroupStatus`: group statuses are never shared.
    pub status: StatusInfo,
}
impl From<proto::WebMessageInfo> for StoredMessage {
    fn from(info: proto::WebMessageInfo) -> Self {
        Self {
            info,
            status: Default::default(),
        }
    }
}
impl StoredMessage {
    /// An upstream-shaped `WAMessage` as JSON: the `WebMessageInfo`, its
    /// `statusKind` and `isGroupStatus`, and a `pollAddOption` (upstream's
    /// shape: `pollCreationMessageKey`, `addOption`, `metadata`), which goes
    /// into the message as `pollAddOptionMessage`.
    pub fn from_value(value: &serde_json::Value) -> Result<Self, crate::proto_json::Error> {
        use crate::proto_json::JsonField;
        let mut info = proto::WebMessageInfo::from_value(value)?;
        if let Some(add) = value.get("pollAddOption").filter(|v| !v.is_null()) {
            let add = proto::message::PollAddOptionMessage::from_value(add)?;
            info.message
                .get_or_insert_with(Default::default)
                .poll_add_option_message = Some(Box::new(add));
        }
        let status = StatusInfo {
            status_kind: value
                .get("statusKind")
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            is_group_status: value.get("isGroupStatus") == Some(&serde_json::Value::Bool(true)),
        };
        Ok(Self { info, status })
    }
    fn key(&self) -> Option<&proto::MessageKey> {
        self.info.key.as_ref()
    }
    fn id(&self) -> Option<&str> {
        nonempty(self.key().and_then(|k| k.id.as_deref()))
    }
    fn remote_jid(&self) -> Option<&str> {
        nonempty(self.key().and_then(|k| k.remote_jid.as_deref()))
    }
    fn is_ours(&self) -> bool {
        self.key().and_then(|k| k.from_me) == Some(true)
    }
    fn participant(&self) -> Option<&str> {
        nonempty(self.key().and_then(|k| k.participant.as_deref()))
    }
    fn in_chat(&self, group: &str) -> bool {
        self.remote_jid()
            .is_some_and(|chat| jid::normalized_user(chat) == group)
    }
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.filter(|s| !s.is_empty())
}
/// JavaScript's `areJidsSameUser`: two absent or undecodable users are the
/// same.
fn same_user(a: Option<&str>, b: Option<&str>) -> bool {
    let user = |v: Option<&str>| v.and_then(jid::Jid::parse).map(|j| j.user);
    user(a) == user(b)
}

fn varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}
/// A length-delimited field (upstream's `bytesField`).
fn bytes_field(field: u64, bytes: &[u8], out: &mut Vec<u8>) {
    varint(field << 3 | 2, out);
    varint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}
/// A `WebMessageInfo` as upstream writes a bundled one: as it is, or, when
/// its message holds a poll option (field 121), the info without its
/// message followed by field 2: the message without field 121, then field
/// 121.
fn encode_info(info: &proto::WebMessageInfo) -> Vec<u8> {
    let Some(add) = info
        .message
        .as_ref()
        .and_then(|m| m.poll_add_option_message.as_deref())
    else {
        return info.encode_to_vec();
    };
    let mut message = info.message.clone().unwrap_or_default();
    message.poll_add_option_message = None;
    let mut message_bytes = message.encode_to_vec();
    bytes_field(
        POLL_ADD_OPTION_MESSAGE_FIELD,
        &add.encode_to_vec(),
        &mut message_bytes,
    );
    let mut rest = info.clone();
    rest.message = None;
    let mut out = rest.encode_to_vec();
    bytes_field(2, &message_bytes, &mut out);
    out
}

/// Upstream's `encodeGroupHistory`: the `GroupHistory` plaintext before
/// compression. Messages are field 1, associated lists 2 (their messages,
/// parent key and association type), comments 3, out-of-window pins 4 and
/// the theme 5.
pub fn encode(history: &GroupHistory) -> Vec<u8> {
    let mut out = vec![];
    for message in &history.messages {
        bytes_field(1, &encode_info(message), &mut out);
    }
    for list in &history.lists {
        let mut inner = vec![];
        for message in &list.messages {
            bytes_field(1, &encode_info(message), &mut inner);
        }
        if let Some(parent) = &list.parent {
            bytes_field(2, &parent.encode_to_vec(), &mut inner);
        }
        if let Some(kind) = list.association_type {
            varint(3 << 3, &mut inner);
            varint(kind, &mut inner);
        }
        bytes_field(2, &inner, &mut out);
    }
    for message in &history.comments {
        bytes_field(3, &encode_info(message), &mut out);
    }
    for message in &history.pins {
        bytes_field(4, &encode_info(message), &mut out);
    }
    if let Some(theme) = &history.theme {
        bytes_field(5, &encode_info(theme), &mut out);
    }
    out
}

/// Upstream's `compressGroupHistory`: zlib (RFC 1950), as WA Web's
/// `fflate.zlibSync`. The bytes differ from Node's zlib (flate2 compresses
/// differently); both inflate to the same plaintext.
pub fn compress(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut encoder = flate2::write::ZlibEncoder::new(vec![], flate2::Compression::default());
    // Writing to a Vec does not fail.
    let _ = encoder.write_all(bytes);
    encoder.finish().unwrap_or_default()
}

/// Whether the message is view-once media, looking through ephemeral and
/// the other wrappers upstream's `isViewOnceContent` opens.
fn is_view_once_content(message: Option<&proto::Message>, depth: usize) -> bool {
    let Some(message) = message else {
        return false;
    };
    if message.view_once_message.is_some()
        || message.view_once_message_v2.is_some()
        || message.view_once_message_v2_extension.is_some()
    {
        return true;
    }
    let inner = [
        message.ephemeral_message.as_deref(),
        message.document_with_caption_message.as_deref(),
        message.edited_message.as_deref(),
    ]
    .into_iter()
    .flatten()
    .find_map(|wrapper| wrapper.message.as_deref())
    .or_else(|| {
        message
            .device_sent_message
            .as_deref()
            .and_then(|d| d.message.as_deref())
    });
    // Upstream recurses without a bound; a message nests at most this deep
    // before prost refuses to decode it.
    if depth < 100 && inner.is_some_and(|inner| is_view_once_content(Some(inner), depth + 1)) {
        return true;
    }
    crate::relay::normalize(Some(message)).is_some_and(|content| {
        content
            .image_message
            .as_ref()
            .is_some_and(|m| m.view_once == Some(true))
            || content
                .video_message
                .as_ref()
                .is_some_and(|m| m.view_once == Some(true))
            || content
                .audio_message
                .as_ref()
                .is_some_and(|m| m.view_once == Some(true))
    })
}

/// Upstream's `isGroupHistoryShareableMessage`
/// (WAWebGroupHistorySupportedMessageTypesUtil): text, image, audio, voice
/// note, video note, video, contacts, location, document, sticker, group
/// invite, polls and votes, events and event answers, albums, and revoked
/// messages; never a group status or view-once media.
pub fn is_shareable(message: &StoredMessage) -> bool {
    let info = &message.info;
    if info.message_stub_type == Some(proto::web_message_info::StubType::Revoke as i32) {
        return true;
    }
    if message.status.status_kind.is_some()
        || crate::messages::status::is_group_status_message(
            message.status.is_group_status,
            info.message.as_ref(),
        )
    {
        return false;
    }
    if is_view_once_content(info.message.as_ref(), 0) {
        return false;
    }
    let Some(c) = crate::relay::normalize(info.message.as_ref()) else {
        return false;
    };
    c.conversation.as_deref().is_some_and(|s| !s.is_empty())
        || c.extended_text_message.is_some()
        || c.image_message.is_some()
        || c.audio_message.is_some()
        || c.ptv_message.is_some()
        || c.video_message.is_some()
        || c.contact_message.is_some()
        || c.contacts_array_message.is_some()
        || c.location_message.is_some()
        || c.document_message.is_some()
        || c.sticker_message.is_some()
        || c.group_invite_message.is_some()
        || c.poll_creation_message.is_some()
        || c.poll_creation_message_v2.is_some()
        || c.poll_creation_message_v3.is_some()
        || c.poll_creation_message_v5.is_some()
        || c.poll_creation_message_v6.is_some()
        || c.poll_update_message.is_some()
        || c.event_message.is_some()
        || c.enc_event_response_message.is_some()
        || c.album_message.is_some()
}

fn timestamp(message: &StoredMessage) -> u64 {
    message.info.message_timestamp.unwrap_or(0)
}
fn expired(message: &StoredMessage, now: u64) -> bool {
    super::is_expired_disappearing(&message.info, now)
}

/// Upstream's `selectGroupHistoryMessages` (WAWebRetrieveMessagesForBundle):
/// messages of the group, of a shareable type, from the time window (not
/// older than `now - time_limit_seconds`, not after `now`), not failed
/// (`status` ERROR; pending ones are shared, as Baileys never updates
/// them), not an expired disappearing message, each once. Newest first, at
/// most `limit` (capped at [`MESSAGE_COUNT_LIMIT`]).
pub fn select_messages<'a>(
    group: &str,
    messages: &'a [StoredMessage],
    now: u64,
    limit: Option<usize>,
    time_limit_seconds: f64,
) -> Vec<&'a StoredMessage> {
    let group = jid::normalized_user(group);
    let oldest = now as f64 - time_limit_seconds;
    let mut seen = std::collections::HashSet::new();
    let mut selected: Vec<_> = messages
        .iter()
        .filter(|message| {
            let Some(id) = message.id() else {
                return false;
            };
            if !message.in_chat(&group) {
                return false;
            }
            let t = timestamp(message);
            if t == 0 || (t as f64) < oldest || t > now {
                return false;
            }
            if message.info.status == Some(proto::web_message_info::Status::Error as i32) {
                return false;
            }
            if expired(message, now) || !is_shareable(message) {
                return false;
            }
            seen.insert(format!(
                "{id}:{}:{}",
                message.participant().unwrap_or(""),
                if message.is_ours() { 1 } else { 0 }
            ))
        })
        .collect();
    selected.sort_by_key(|m| std::cmp::Reverse(timestamp(m)));
    selected.truncate(
        limit
            .unwrap_or(MESSAGE_COUNT_LIMIT)
            .min(MESSAGE_COUNT_LIMIT),
    );
    selected
}

/// Upstream's `selectOutOfWindowPinnedMessages`
/// (WAWebRetrieveOutOfWindowPinsForBundle): of the `limit` most recent pins
/// (`pinned`, most recently pinned first), those of the group not in the
/// bundle already, older than the time window, not expired, not media
/// (image, video, audio, video note, document, sticker) and shareable.
pub fn select_out_of_window_pins<'a>(
    group: &str,
    pinned: &'a [StoredMessage],
    in_window: &[&StoredMessage],
    now: u64,
    time_limit_seconds: f64,
    limit: usize,
) -> Vec<&'a StoredMessage> {
    let group = jid::normalized_user(group);
    let identity = |m: &StoredMessage| {
        let key = m.key();
        format!(
            "{}:{}",
            key.and_then(|k| k.id.as_deref()).unwrap_or("undefined"),
            if m.is_ours() {
                "me".to_owned()
            } else {
                jid::normalized_user(key.and_then(|k| k.participant.as_deref()).unwrap_or(""))
            }
        )
    };
    let in_window: std::collections::HashSet<_> = in_window.iter().map(|m| identity(m)).collect();
    let oldest = now as f64 - time_limit_seconds;
    pinned
        .iter()
        .take(limit)
        .filter(|m| {
            if m.id().is_none() || in_window.contains(&identity(m)) || !m.in_chat(&group) {
                return false;
            }
            let t = timestamp(m);
            if t == 0 || t as f64 >= oldest || expired(m, now) {
                return false;
            }
            let media = crate::relay::normalize(m.info.message.as_ref()).is_some_and(|c| {
                c.image_message.is_some()
                    || c.video_message.is_some()
                    || c.audio_message.is_some()
                    || c.ptv_message.is_some()
                    || c.document_message.is_some()
                    || c.sticker_message.is_some()
            });
            !media && is_shareable(m)
        })
        .collect()
}

/// Whether a key names the same author as `parent` (upstream's
/// `sameAuthor`): our own messages match each other, anyone else's by the
/// participant's user.
fn same_author(key: &proto::MessageKey, parent: &proto::MessageKey) -> bool {
    let me = |k: &proto::MessageKey| k.from_me == Some(true);
    if me(key) || me(parent) {
        me(key) == me(parent)
    } else {
        nonempty(parent.participant.as_deref()).is_some()
            && same_user(
                nonempty(key.participant.as_deref()),
                parent.participant.as_deref(),
            )
    }
}
/// Whether `parent` names one of the bundled messages (upstream's
/// `hasBundledParent`): by author when it names one, else the only bundled
/// message with its ID.
fn has_bundled_parent(
    bundled: &std::collections::HashMap<&str, Vec<&proto::MessageKey>>,
    parent: Option<&proto::MessageKey>,
) -> bool {
    let Some(parent) = parent else {
        return false;
    };
    let Some(candidates) = nonempty(parent.id.as_deref()).and_then(|id| bundled.get(id)) else {
        return false;
    };
    if parent.from_me == Some(true) || nonempty(parent.participant.as_deref()).is_some() {
        candidates.iter().any(|key| {
            let me = |k: &proto::MessageKey| k.from_me == Some(true);
            if me(key) || me(parent) {
                me(key) == me(parent)
            } else {
                nonempty(key.participant.as_deref()).is_some()
                    && same_user(
                        key.participant.as_deref(),
                        nonempty(parent.participant.as_deref()),
                    )
            }
        })
    } else {
        candidates.len() == 1
    }
}

/// Upstream's `buildPollAddOptionLists`: poll options added to the shared
/// polls, one list per poll (association type POLL_ADD_OPTION). An option
/// needs its `pollAddOptionMessage` and a
/// `messageContextInfo.messageAssociation.parentMessageKey` naming a shared
/// poll of the same chat, by author when the key names one.
pub fn poll_add_option_lists(
    shared: &[&StoredMessage],
    add_options: &[StoredMessage],
    now: u64,
) -> Vec<AssociatedList> {
    let mut shared_by_id: std::collections::HashMap<String, Vec<proto::MessageKey>> =
        Default::default();
    for message in shared {
        let content = crate::relay::normalize(message.info.message.as_ref());
        let is_poll = content.is_some_and(|c| {
            c.poll_creation_message.is_some()
                || c.poll_creation_message_v2.is_some()
                || c.poll_creation_message_v3.is_some()
                || c.poll_creation_message_v5.is_some()
                || c.poll_creation_message_v6.is_some()
        });
        let Some(id) = message.id().filter(|_| is_poll) else {
            continue;
        };
        let key = message.key().cloned().unwrap_or_default();
        // The key as `to_web_message_info` writes it.
        let author = if message.is_ours() {
            None
        } else {
            nonempty(key.participant.as_deref())
                .or(nonempty(message.info.participant.as_deref()))
                .map(str::to_owned)
        };
        shared_by_id
            .entry(id.to_owned())
            .or_default()
            .push(proto::MessageKey {
                remote_jid: key.remote_jid.clone(),
                from_me: Some(message.is_ours()),
                id: key.id.clone(),
                participant: author,
            });
    }
    let find_parent = |child: &StoredMessage, parent: &proto::MessageKey| {
        let candidates: Vec<&proto::MessageKey> = parent
            .id
            .as_deref()
            .and_then(|id| shared_by_id.get(id))
            .into_iter()
            .flatten()
            .filter(|key| {
                let (Some(a), Some(b)) = (nonempty(key.remote_jid.as_deref()), child.remote_jid())
                else {
                    return false;
                };
                jid::are_same_user(a, b)
            })
            .collect();
        if parent.from_me == Some(true) || nonempty(parent.participant.as_deref()).is_some() {
            candidates
                .into_iter()
                .find(|key| same_author(key, parent))
                .cloned()
        } else if candidates.len() == 1 {
            Some(candidates[0].clone())
        } else {
            None
        }
    };
    let mut lists: indexmap::IndexMap<String, AssociatedList> = Default::default();
    for message in add_options {
        let content = message.info.message.as_ref();
        let Some(parent) = content
            .and_then(|m| m.message_context_info.as_ref())
            .and_then(|c| c.message_association.as_ref())
            .and_then(|a| a.parent_message_key.as_ref())
            .filter(|p| nonempty(p.id.as_deref()).is_some())
        else {
            continue;
        };
        if content.is_none_or(|m| m.poll_add_option_message.is_none()) || expired(message, now) {
            continue;
        }
        let Some(poll) = find_parent(message, parent) else {
            continue;
        };
        let list_key = format!(
            "{}:{}",
            poll.id.as_deref().unwrap_or(""),
            if poll.from_me == Some(true) {
                "me"
            } else {
                poll.participant.as_deref().unwrap_or("")
            }
        );
        let list = lists.entry(list_key).or_insert_with(|| AssociatedList {
            messages: vec![],
            parent: Some(poll.clone()),
            association_type: Some(POLL_ADD_OPTION_ASSOCIATION),
        });
        let mut info = to_web_message_info(message);
        // Upstream adds the option back to the converted message.
        if let Some(info) = info.message.as_mut() {
            info.poll_add_option_message = content.and_then(|m| m.poll_add_option_message.clone());
        }
        list.messages.push(info);
    }
    lists.into_values().collect()
}

/// Upstream's `toGroupHistoryWebMessageInfo`
/// (WAWebMessagePluginGenerateWebMessageInfo): the key (with the author,
/// unless ours), message, time, PENDING, the author, and the disappearing
/// timer, revoke time, reactions, votes, pin, event answers, keep, secret
/// and comment metadata; receipts and other local state are not shared,
/// nor is a poll option (field 121, upstream's separate `pollAddOption`).
pub fn to_web_message_info(message: &StoredMessage) -> proto::WebMessageInfo {
    let m = &message.info;
    let key = m.key.clone().unwrap_or_default();
    let participant = if message.is_ours() {
        None
    } else {
        nonempty(key.participant.as_deref())
            .or(nonempty(m.participant.as_deref()))
            .map(str::to_owned)
    };
    proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: key.remote_jid,
            from_me: Some(message.is_ours()),
            id: key.id,
            participant: participant.clone(),
        }),
        // Upstream's `pollAddOption` is not a field it copies.
        message: m.message.clone().map(|mut message| {
            message.poll_add_option_message = None;
            message
        }),
        message_timestamp: m.message_timestamp,
        status: Some(proto::web_message_info::Status::Pending as i32),
        participant,
        ephemeral_start_timestamp: m.ephemeral_start_timestamp,
        ephemeral_duration: m.ephemeral_duration,
        revoke_message_timestamp: m.revoke_message_timestamp,
        reactions: m.reactions.clone(),
        poll_updates: m.poll_updates.clone(),
        pin_in_chat: m.pin_in_chat.clone(),
        event_responses: m.event_responses.clone(),
        keep_in_chat: m.keep_in_chat.clone(),
        message_secret: m.message_secret.clone(),
        comment_metadata: m.comment_metadata.clone(),
        message_stub_type: m
            .message_stub_type
            .filter(|t| *t == proto::web_message_info::StubType::Revoke as i32),
        ..Default::default()
    }
}

/// What `send_group_history` takes besides the messages (upstream's
/// `SendGroupHistoryOptions` without the sending ones).
#[derive(Debug, Clone, Default)]
pub struct Selection<'a> {
    /// At most this many messages (default and WA Web's limit: 100).
    pub limit: Option<usize>,
    /// Only messages newer than this many seconds (default and WA Web's
    /// limit: 30 days); must be a positive number.
    pub time_limit_seconds: Option<f64>,
    /// The group's pinned messages, most recently pinned first.
    pub pinned_messages: &'a [StoredMessage],
    /// Comments on the shared messages (`commentMessages`).
    pub comment_messages: &'a [StoredMessage],
    /// The chat theme message (`themeMessage`).
    pub theme_message: Option<&'a StoredMessage>,
    /// Options added to shared polls (`pollAddOptionMessages`).
    pub poll_add_option_messages: &'a [StoredMessage],
}

/// A bundle ready to compress and upload.
#[derive(Debug, Clone, PartialEq)]
pub struct Prepared {
    /// The in-window messages, newest first.
    pub selected: Vec<StoredMessage>,
    /// Every bundled record: messages, pins, comments, the theme and poll
    /// options, for the expiry check before the upload.
    pub records: Vec<StoredMessage>,
    /// The `GroupHistory` plaintext (`encode`d).
    pub encoded: Vec<u8>,
    /// `encoded`, compressed.
    pub compressed: Vec<u8>,
}

/// What upstream's `sendGroupHistory` does between resolving the receivers
/// and the upload: check the time limit (400), select the messages (400
/// when none is left), the out-of-window pin, the comments on bundled
/// messages, the theme of this group and the poll options; refuse more
/// than [`MAX_RECORDS`] records (413), an encoded bundle over 64 MiB or a
/// compressed one a receiver would not download (413).
pub fn prepare(
    group: &str,
    messages: &[StoredMessage],
    selection: &Selection<'_>,
    now: u64,
) -> Result<Prepared, Error> {
    if let Some(limit) = selection.time_limit_seconds
        && !(limit.is_finite() && limit > 0.0)
    {
        return Err(Error::Invalid(
            "timeLimitSeconds must be a positive number".into(),
        ));
    }
    let time_limit = selection
        .time_limit_seconds
        .unwrap_or(TIME_LIMIT_SECONDS as f64)
        .min(TIME_LIMIT_SECONDS as f64);
    let selected = select_messages(group, messages, now, selection.limit, time_limit);
    if selected.is_empty() {
        return Err(Error::Invalid(
            "none of the messages can be shared as group history".into(),
        ));
    }
    let pins = select_out_of_window_pins(
        group,
        selection.pinned_messages,
        &selected,
        now,
        time_limit,
        PIN_LIMIT,
    );
    let mut bundled: std::collections::HashMap<&str, Vec<&proto::MessageKey>> = Default::default();
    for message in selected.iter().chain(&pins) {
        if let (Some(id), Some(key)) = (message.id(), message.key()) {
            bundled.entry(id).or_default().push(key);
        }
    }
    let group_user = jid::normalized_user(group);
    let comments: Vec<&StoredMessage> = selection
        .comment_messages
        .iter()
        .filter(|m| {
            m.id().is_some()
                && m.in_chat(&group_user)
                && !expired(m, now)
                && has_bundled_parent(
                    &bundled,
                    m.info
                        .comment_metadata
                        .as_ref()
                        .and_then(|c| c.comment_parent_key.as_ref()),
                )
        })
        .collect();
    let theme = selection
        .theme_message
        .filter(|m| m.in_chat(&group_user) && !expired(m, now));
    let lists = poll_add_option_lists(&selected, selection.poll_add_option_messages, now);
    let count = selected.len()
        + pins.len()
        + comments.len()
        + usize::from(theme.is_some())
        + lists.iter().map(|l| 1 + l.messages.len()).sum::<usize>();
    if count > MAX_RECORDS {
        return Err(Error::TooLarge("group history bundle has too many records"));
    }
    let history = GroupHistory {
        messages: selected.iter().map(|m| to_web_message_info(m)).collect(),
        lists: lists.clone(),
        comments: comments.iter().map(|m| to_web_message_info(m)).collect(),
        pins: pins.iter().map(|m| to_web_message_info(m)).collect(),
        theme: theme.map(to_web_message_info),
    };
    let encoded = encode(&history);
    if encoded.len() > MAX_INFLATED_BYTES {
        return Err(Error::TooLarge("group history bundle is too large"));
    }
    let compressed = compress(&encoded);
    // AES-CBC padding adds up to 16 bytes and the MAC 10.
    if compressed.len() + 26 > MAX_DOWNLOAD_BYTES {
        return Err(Error::TooLarge("group history bundle is too large"));
    }
    let mut records: Vec<StoredMessage> = selected
        .iter()
        .chain(&pins)
        .chain(&comments)
        .chain(theme.iter())
        .map(|m| (*m).clone())
        .collect();
    // Poll options are checked as the bundle holds them.
    records.extend(lists.iter().flat_map(|l| {
        l.messages
            .iter()
            .map(|info| StoredMessage::from(info.clone()))
    }));
    Ok(Prepared {
        selected: selected.into_iter().cloned().collect(),
        records,
        encoded,
        compressed,
    })
}

/// One entry of a bundle's `<reporting>` node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportingToken {
    /// The bundled message's ID.
    pub stanza_id: String,
    /// The 16-byte token, absent when the message has no reporting content.
    pub token: Option<Vec<u8>>,
    pub version: Option<u32>,
}

/// Every bundled `WebMessageInfo` as raw bytes, in the order WA Web reads
/// them: messages, list entries, comments, pins (not the theme).
fn bundled_message_bytes(encoded: &[u8]) -> Result<Vec<&[u8]>, Error> {
    let (mut messages, mut lists, mut comments, mut pins) = (vec![], vec![], vec![], vec![]);
    for field in super::read_fields(encoded) {
        let (field, super::Value::Bytes(value)) = field? else {
            continue;
        };
        match field {
            1 => messages.push(value),
            2 => {
                for inner in super::read_fields(value) {
                    if let (1, super::Value::Bytes(bytes)) = inner? {
                        lists.push(bytes);
                    }
                }
            }
            3 => comments.push(value),
            4 => pins.push(value),
            _ => {}
        }
    }
    messages.extend(lists);
    messages.extend(comments);
    messages.extend(pins);
    Ok(messages)
}

/// Upstream's `generateGroupHistoryReportingTokens`
/// (WAWebGroupHistoryReportingTokenGenerator): for each bundled message
/// with an ID, HMAC-SHA256 (16 bytes) over its reporting content, keyed
/// from the bundle's message secret, the message's ID, our LID user JID
/// (`sender`) and the group; an ID without a token when the message has no
/// reporting content. `encoded` is the uncompressed `GroupHistory`.
pub fn reporting_tokens(
    encoded: &[u8],
    secret: &[u8],
    sender: &str,
    group: &str,
) -> Result<Vec<ReportingToken>, Error> {
    let mut tokens = vec![];
    for info in bundled_message_bytes(encoded)? {
        let mut stanza_id = None;
        let mut message = None;
        for field in super::read_fields(info) {
            match field? {
                (1, super::Value::Bytes(bytes)) => {
                    stanza_id = proto::MessageKey::decode(bytes)?
                        .id
                        .filter(|id| !id.is_empty());
                }
                (2, super::Value::Bytes(bytes)) => message = Some(bytes),
                _ => {}
            }
        }
        let Some(stanza_id) = stanza_id else {
            continue;
        };
        let content = message
            .and_then(crate::reporting::extract_content)
            .filter(|c| !c.is_empty());
        let Some(content) = content else {
            tokens.push(ReportingToken {
                stanza_id,
                token: None,
                version: None,
            });
            continue;
        };
        let key = crate::reporting::token_key(secret, &stanza_id, sender, group)
            .map_err(|e| Error::Invalid(e.to_string()))?;
        tokens.push(ReportingToken {
            stanza_id,
            token: Some(crate::crypto::hmac_sha256(&content, &key)[..16].to_vec()),
            version: Some(REPORTING_TOKEN_VERSION),
        });
    }
    Ok(tokens)
}

/// Upstream's `buildGroupHistoryReportingNode`
/// (WAWebGroupHistoryReportingTokenUtils): `<reporting>` with a
/// `<message id>` per token, holding its `<reporting_token v>`.
pub fn reporting_node(tokens: &[ReportingToken]) -> Option<BinaryNode> {
    if tokens.is_empty() {
        return None;
    }
    Some(
        BinaryNode::new("reporting").with_content(NodeContent::Children(
            tokens
                .iter()
                .map(|t| {
                    let node = BinaryNode::new("message").attr("id", &t.stanza_id);
                    match (&t.token, t.version) {
                        (Some(token), Some(version)) => {
                            node.with_content(NodeContent::Children(vec![
                                BinaryNode::new("reporting_token")
                                    .attr("v", version.to_string())
                                    .with_content(NodeContent::Bytes(token.clone())),
                            ]))
                        }
                        _ => node,
                    }
                })
                .collect(),
        )),
    )
}
