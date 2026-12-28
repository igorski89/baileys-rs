//! Posting to channels (newsletters) as upstream 7.3.1 does (roadmap track 6),
//! behind `socket::Config::channel_posts`: the publish stanza (7.1.1 rows 8-10,
//! 7.2.3 rows 15 and 16) and what goes with it. The socket side (ACK tracking,
//! the send flow) is in `socket::channels`.
use crate::{
    binary::{BinaryNode, NodeContent},
    jid, proto, relay,
};
use indexmap::IndexMap;
use std::collections::{HashMap, VecDeque};

/// Why a channel operation was refused, with upstream's messages and status codes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("Channel mutation key must match the destination channel")]
    MutationChannel,
    #[error("Channel edits and deletes require the original message ID")]
    MutationId,
    #[error(
        "Channel deletes require the original server ID (server_id). Wait for the ACK or use the key from messages.update."
    )]
    DeleteServerId,
    #[error("Channel reaction key must match the destination channel")]
    ReactionChannel,
    #[error(
        "Channel reactions require the original server ID (server_id). Wait for the ACK or use the key from messages.update."
    )]
    ReactionServerId,
    /// Another edit, delete or reaction for the same post is still waiting
    /// for its acknowledgement.
    #[error("A channel operation is already awaiting acknowledgement for this message")]
    Pending,
    /// No acknowledgement came within the query timeout.
    #[error("Timed Out")]
    Timeout,
    /// The server's acknowledgement carried this error.
    #[error("Server rejected the message")]
    Rejected { status: u16 },
    /// `newsletter_react_message`'s acknowledgement carried this error.
    #[error("Server rejected the newsletter reaction")]
    ReactionRejected { status: u16 },
}
impl Error {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Pending => 409,
            Self::Timeout => 408,
            Self::Rejected { status } | Self::ReactionRejected { status } => *status,
            _ => 400,
        }
    }
}

/// An edit or a delete of a post: sent under the post's own ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    Edit,
    Revoke,
}

/// What a channel upload answered (upstream's `newsletterMediaHandles`
/// entry): the handle goes out as the stanza's `media_id` only while the sent
/// payload still points at this upload.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Upload {
    pub handle: String,
    pub url: Option<String>,
    pub direct_path: Option<String>,
}
impl Upload {
    /// Upstream's `isSameNewsletterUpload`: both paths must match, and the
    /// upload must have had one.
    pub fn matches(&self, url: Option<&str>, direct_path: Option<&str>) -> bool {
        (self.url.is_some() || self.direct_path.is_some())
            && self.url.as_deref() == url
            && self.direct_path.as_deref() == direct_path
    }
}

/// The media payload's upload paths (`url`, `directPath`), of the first
/// content field that has them.
pub fn upload_paths(message: &proto::Message) -> Option<(Option<&str>, Option<&str>)> {
    macro_rules! paths {
        ($($field:ident),*) => {
            $(if let Some(p) = &message.$field {
                return Some((p.url.as_deref(), p.direct_path.as_deref()));
            })*
        };
    }
    paths!(
        image_message,
        video_message,
        audio_message,
        document_message,
        sticker_message,
        ptv_message
    );
    None
}

/// Media types a channel post is published as `type="media"` with (upstream 7.3.1).
const MEDIA_TYPES: [&str; 11] = [
    "audio",
    "collection",
    "document",
    "gif",
    "image",
    "ptt",
    "ptv",
    "sticker",
    "url",
    "vcard",
    "video",
];

/// The `mediatype` of a post: `url` for text with a link preview, `ptv` for
/// a video note, otherwise the stanza media type.
pub fn post_media_type(message: &proto::Message) -> &'static str {
    if message
        .extended_text_message
        .as_ref()
        .and_then(|m| m.matched_text.as_deref())
        .is_some_and(|text| !js_trim(text).is_empty())
    {
        "url"
    } else if message.ptv_message.is_some() {
        "ptv"
    } else {
        relay::media_type(message)
    }
}
fn js_trim(text: &str) -> &str {
    // JavaScript's whitespace and line terminators (no U+0085, as `trim`).
    text.trim_matches(|c: char| {
        matches!(c, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
    })
}

/// `message_association_type` for associated channel media (the channel
/// delivery schema's values).
fn association_type(message: &proto::Message) -> Option<&'static str> {
    use proto::message_association::AssociationType as T;
    let kind = message
        .message_context_info
        .as_ref()?
        .message_association
        .as_ref()?
        .association_type?;
    match T::try_from(kind).ok()? {
        T::MediaPoll => Some("media_poll"),
        T::HdImageDualUpload => Some("hd_image_dual_upload"),
        T::HdVideoDualUpload => Some("hd_video_dual_upload"),
        T::HevcVideoDualUpload => Some("hevc_video_dual_upload"),
        _ => None,
    }
}

pub struct Post<'a> {
    pub destination: &'a str,
    pub id: &'a str,
    /// The message after `patchMessageBeforeSending`; ignored for a revoke.
    pub patched: &'a proto::Message,
    pub mutation: Option<Mutation>,
    pub subscriber_only: bool,
    /// The upload of this send, if it was channel media.
    pub upload: Option<&'a Upload>,
    pub additional_attributes: &'a IndexMap<String, String>,
}

/// The publish stanza of a post, an edit or a delete, as upstream 7.3.1's
/// newsletter branch of `relayMessage` builds it.
pub fn post_stanza(post: Post<'_>) -> BinaryNode {
    let empty = proto::Message::default();
    let patched = if post.mutation == Some(Mutation::Revoke) {
        &empty
    } else {
        post.patched
    };
    let normalized = relay::normalize(Some(patched)).unwrap_or(patched);
    let media_type = post_media_type(normalized);
    let is_media = MEDIA_TYPES.contains(&media_type);
    let handle = post.upload.filter(|upload| {
        upload_paths(normalized).is_some_and(|(url, path)| upload.matches(url, path))
    });
    let poll = normalized
        .poll_creation_message
        .as_deref()
        .or(normalized.poll_creation_message_v2.as_deref())
        .or(normalized.poll_creation_message_v3.as_deref())
        .or(normalized.poll_creation_message_v5.as_deref())
        .or(normalized.poll_creation_message_v6.as_deref());
    let poll_result = normalized.poll_result_snapshot_message.is_some()
        || normalized.poll_result_snapshot_message_v3.is_some();
    let kind = if is_media {
        "media"
    } else if post.mutation.is_some() {
        "text"
    } else if poll.is_some() || poll_result {
        "poll"
    } else {
        relay::message_type(Some(patched))
    };
    // WhatsApp Web merges every meta attribute into one <meta> child.
    let mut meta = BinaryNode::new("meta");
    if post.mutation.is_none() {
        if let Some(poll) = poll {
            meta = meta.attr("polltype", "creation").attr(
                "contenttype",
                if poll.poll_content_type == Some(proto::message::PollContentType::Image as i32) {
                    "image"
                } else {
                    "text"
                },
            );
        } else if poll_result {
            meta = meta.attr("polltype", "result_snapshot");
        }
        if is_media && let Some(association) = association_type(patched) {
            meta = meta.attr("message_association_type", association);
        }
    }
    if post.subscriber_only && (kind == "text" || is_media || poll.is_some() || poll_result) {
        meta = meta.attr("is_wamo_sub", "true");
    }
    let mut content = vec![];
    if !meta.attrs.is_empty() {
        content.push(meta);
    }
    let mut plaintext = BinaryNode::new("plaintext");
    if is_media {
        plaintext = plaintext.attr("mediatype", media_type);
    }
    if post.mutation != Some(Mutation::Revoke) {
        plaintext = plaintext.with_content(NodeContent::Bytes(relay::encode_newsletter_message(
            patched,
        )));
    }
    content.push(plaintext);
    let mut node = BinaryNode::new("message")
        .attr("to", post.destination)
        .attr("id", post.id)
        .attr("type", kind);
    if post.mutation.is_none()
        && is_media
        && let Some(upload) = handle
    {
        node = node.attr("media_id", upload.handle.as_str());
    }
    match post.mutation {
        Some(Mutation::Edit) => node = node.attr("edit", "3"),
        Some(Mutation::Revoke) => node = node.attr("edit", "8"),
        None => {}
    }
    node.attrs.extend(post.additional_attributes.clone());
    node.with_content(NodeContent::Children(content))
}

/// A reaction to a post (WASmaxMessagePublishNewsletterRPC): its own stanza
/// with the post's server ID, and `edit="7"` with an empty `<reaction>` to
/// take it back.
pub fn reaction_stanza(
    destination: &str,
    id: &str,
    server_id: &str,
    reaction: Option<&str>,
    additional_attributes: &IndexMap<String, String>,
) -> BinaryNode {
    let reaction = reaction.filter(|text| !text.is_empty());
    let mut node = BinaryNode::new("message")
        .attr("to", destination)
        .attr("id", id)
        .attr("type", "reaction")
        .attr("server_id", server_id);
    if reaction.is_none() {
        node = node.attr("edit", "7");
    }
    node.attrs.extend(additional_attributes.clone());
    let mut child = BinaryNode::new("reaction");
    if let Some(code) = reaction {
        child = child.attr("code", code);
    }
    node.with_content(NodeContent::Children(vec![child]))
}

/// Whether a key's chat is another chat than `destination` (upstream
/// compares both normalized; a key without a chat matches).
pub fn other_chat(key_chat: Option<&str>, destination: &str) -> bool {
    key_chat.is_some_and(|chat| jid::normalized_user(chat) != jid::normalized_user(destination))
}

/// The server IDs of recent publishes, by (channel, message ID): upstream's
/// `newsletterServerIds`, an LRU of 1024.
#[derive(Debug, Default)]
pub struct ServerIds {
    ids: HashMap<(String, String), String>,
    order: VecDeque<(String, String)>,
}
impl ServerIds {
    pub const CAPACITY: usize = 1024;
    pub fn get(&mut self, jid: &str, id: &str) -> Option<String> {
        let key = (jid.to_owned(), id.to_owned());
        let found = self.ids.get(&key).cloned()?;
        self.touch(&key);
        Some(found)
    }
    pub fn set(&mut self, jid: &str, id: &str, server_id: &str) {
        let key = (jid.to_owned(), id.to_owned());
        self.ids.insert(key.clone(), server_id.to_owned());
        self.touch(&key);
        while self.order.len() > Self::CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(&oldest);
            }
        }
    }
    pub fn remove(&mut self, jid: &str, id: &str) {
        let key = (jid.to_owned(), id.to_owned());
        if self.ids.remove(&key).is_some() {
            self.order.retain(|k| *k != key);
        }
    }
    fn touch(&mut self, key: &(String, String)) {
        self.order.retain(|k| k != key);
        self.order.push_back(key.clone());
    }
}
