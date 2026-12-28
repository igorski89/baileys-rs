//! Statuses on receive: what upstream 7.3.1 reads from a status stanza
//! (#2904: status-scoped sessions and `statusKind`; #3032: group statuses and
//! status mentions, `Utils/group-status.ts`), and the send half of
//! `group-status.ts` (wrapping a group status post, mention notices).
use crate::{binary::BinaryNode, proto, signal::direct::Scope};
use serde::{Deserialize, Serialize};

/// Upstream's `WAMessage.statusKind`: the audience a publication was posted
/// to, read from the stanza (and a decrypted `groupStatusMessageV2`), never
/// from a quoted status or a mention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StatusKind {
    /// Posted to `status@broadcast`.
    Personal,
    /// A group status: a `<status>` stanza from a group, or a decrypted
    /// `groupStatusMessageV2` post in a group.
    Group,
    /// A `<status>` stanza from a channel.
    Channel,
}
impl StatusKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Group => "group",
            Self::Channel => "channel",
        }
    }
}

/// Upstream's `getStatusSessionMode` (the served `status_infra_1_1_session_split`
/// value, 0 to 3): when a status is decrypted on the status session.
/// Upstream decrypts with `Receiver` when the application gives no mode;
/// here the default is `Disabled`, the behaviour before status sessions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum StatusSessionMode {
    /// 0: never; status stanzas are decrypted on the chat session.
    #[default]
    Disabled,
    /// 1: when the stanza says so (`<meta session_scope="status">`).
    Receiver,
    /// 2: as `Receiver` on receive (the mode only differs for sending).
    Sender,
    /// 3: every `status@broadcast` stanza; a group `<status>` still needs
    /// the explicit `<meta session_scope="status">`.
    Forced,
}
impl StatusSessionMode {
    /// Upstream's number for the mode.
    pub fn as_number(self) -> u8 {
        match self {
            Self::Disabled => 0,
            Self::Receiver => 1,
            Self::Sender => 2,
            Self::Forced => 3,
        }
    }
    /// The mode for upstream's number; `None` outside 0 to 3.
    pub fn from_number(value: u8) -> Option<Self> {
        Some(match value {
            0 => Self::Disabled,
            1 => Self::Receiver,
            2 => Self::Sender,
            3 => Self::Forced,
            _ => return None,
        })
    }
}

// Upstream's jid predicates compare the text: `isJidStatusBroadcast` is
// equality, `isJidGroup` and `isJidNewsletter` are suffixes.
fn from(node: &BinaryNode) -> Option<&str> {
    node.attrs.get("from").map(String::as_str)
}
fn is_status_broadcast(jid: &str) -> bool {
    jid == "status@broadcast"
}
fn is_group(jid: &str) -> bool {
    jid.ends_with("@g.us")
}
fn is_newsletter(jid: &str) -> bool {
    jid.ends_with("@newsletter")
}

/// Upstream's `getStatusSessionScope`: the session a stanza's pairwise parts
/// are decrypted on. A `status@broadcast` stanza, or a group `<status>` with
/// `<meta session_scope="status">`, uses the status session when the stanza
/// asks for it (any mode but `Disabled`) or, for `status@broadcast`, in
/// `Forced` mode.
pub fn session_scope(node: &BinaryNode, mode: StatusSessionMode) -> Scope {
    let Some(from) = from(node).filter(|f| !f.is_empty()) else {
        return Scope::Chat;
    };
    let scoped = node
        .child("meta")
        .and_then(|meta| meta.attrs.get("session_scope"))
        .is_some_and(|scope| scope == "status");
    let status_context =
        is_status_broadcast(from) || (node.tag == "status" && is_group(from) && scoped);
    let status = status_context
        && (mode == StatusSessionMode::Forced || (mode != StatusSessionMode::Disabled && scoped));
    if status { Scope::Status } else { Scope::Chat }
}

/// Upstream's `isGroupStatusStanza`: a `<status>` stanza from a group, or a
/// group stanza with `<meta is_group_status="true">`. WhatsApp Web picks the
/// `status` delivery receipt class by it.
pub fn is_group_status_stanza(node: &BinaryNode) -> bool {
    if !from(node).is_some_and(is_group) {
        return false;
    }
    node.tag == "status"
        || node
            .child("meta")
            .and_then(|meta| meta.attrs.get("is_group_status"))
            .is_some_and(|value| value == "true")
}

/// Upstream's `hasGroupStatusWrapper`: the content is a group status post
/// (`groupStatusMessageV2` or `groupStatusMessage` holding a message).
pub fn has_group_status_wrapper(message: Option<&proto::Message>) -> bool {
    message.is_some_and(|m| {
        m.group_status_message_v2
            .as_ref()
            .is_some_and(|w| w.message.is_some())
            || m.group_status_message
                .as_ref()
                .is_some_and(|w| w.message.is_some())
    })
}

/// Upstream's `isGroupStatusMessage`: a group status post, or an add-on that
/// arrived flagged as a group status (`isGroupStatus`).
pub fn is_group_status_message(is_group_status: bool, message: Option<&proto::Message>) -> bool {
    is_group_status || has_group_status_wrapper(message)
}

/// A status mention notice, as upstream's `getStatusMention` reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusMention {
    /// The mentioned status's ID.
    pub status_id: Option<String>,
    /// The mentioned status's key.
    pub status_key: Option<proto::MessageKey>,
    /// The notice points a group at the status (`groupStatusMentionMessage`),
    /// not a user (`statusMentionMessage`).
    pub is_group_mention: bool,
}

/// Upstream's `getStatusMention`: the status a mention notice points at, or
/// `None` when the message is not one (a `protocolMessage` of type
/// `STATUS_MENTION_MESSAGE` inside `groupStatusMentionMessage` or
/// `statusMentionMessage`; the group form wins).
pub fn status_mention(message: Option<&proto::Message>) -> Option<StatusMention> {
    let message = message?;
    let inner = |wrapper: &Option<Box<proto::message::FutureProofMessage>>| {
        wrapper
            .as_ref()
            .and_then(|w| w.message.as_ref())
            .and_then(|m| m.protocol_message.as_deref())
            .cloned()
    };
    let group = inner(&message.group_status_mention_message);
    let is_group_mention = group.is_some();
    let protocol = group.or_else(|| inner(&message.status_mention_message))?;
    if protocol.r#type != Some(proto::message::protocol_message::Type::StatusMentionMessage as i32)
    {
        return None;
    }
    Some(StatusMention {
        status_id: protocol.key.as_ref().and_then(|k| k.id.clone()),
        status_key: protocol.key,
        is_group_mention,
    })
}

/// Most targets one status may mention (upstream's `MAX_STATUS_MENTIONS`,
/// WASmaxStatusPublishPostBroadcastStatusRPC's `<mentioned_users>`).
pub const MAX_STATUS_MENTIONS: usize = 5;

fn future_proof_inner(
    wrapper: &Option<Box<proto::message::FutureProofMessage>>,
) -> Option<&proto::Message> {
    wrapper.as_ref()?.message.as_deref()
}

/// Upstream's `isGroupStatusAddon`: content that refers to another message
/// (a reaction, a protocol message, a vote, a keep, a pin, ...) rather than
/// being a post, looking inside future-proof wrappers. WA Web sends these to
/// a group status unwrapped, with `<meta is_group_status="true">`.
pub fn is_group_status_addon(message: &proto::Message) -> bool {
    let m = message;
    m.reaction_message.is_some()
        || m.enc_reaction_message.is_some()
        || m.protocol_message.is_some()
        || m.poll_update_message.is_some()
        || m.enc_comment_message.is_some()
        || m.comment_message.is_some()
        || m.enc_event_response_message.is_some()
        || m.secret_encrypted_message.is_some()
        || m.keep_in_chat_message.is_some()
        || m.pin_in_chat_message.is_some()
        || m.sender_key_distribution_message.is_some()
        || m.group_status_message_v2.is_some()
        || m.group_status_message.is_some()
        || [
            &m.ephemeral_message,
            &m.view_once_message,
            &m.view_once_message_v2,
            &m.view_once_message_v2_extension,
            &m.document_with_caption_message,
        ]
        .into_iter()
        .filter_map(future_proof_inner)
        .any(is_group_status_addon)
}

/// Upstream's `wrapGroupStatusMessage`: content as a group status post,
/// `groupStatusMessageV2 { message }`, with `messageContextInfo` kept on the
/// outer message, plain text turned into extended text and the content's
/// `contextInfo.isGroupStatus` set. An add-on comes back unchanged.
pub fn wrap_group_status_message(mut message: proto::Message) -> proto::Message {
    if is_group_status_addon(&message) {
        return message;
    }
    let context = message.message_context_info.take();
    if let Some(text) = message.conversation.take() {
        message.extended_text_message = Some(Box::new(proto::message::ExtendedTextMessage {
            text: Some(text),
            ..Default::default()
        }));
    }
    crate::messages::generation::mark_group_status(&mut message);
    proto::Message {
        group_status_message_v2: Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(message)),
        })),
        message_context_info: context,
        ..Default::default()
    }
}

/// Upstream's `generateStatusMentionMessage`: the notice telling `target`
/// that a status mentions it, `groupStatusMentionMessage` for a group and
/// `statusMentionMessage` for a user, each holding a `protocolMessage` of
/// type `STATUS_MENTION_MESSAGE` with the status's key (without its
/// participant).
pub fn status_mention_message(
    status_key: &proto::MessageKey,
    target: &str,
) -> Result<proto::Message, crate::messages::addon_send::Invalid> {
    if status_key.id.as_deref().is_none_or(str::is_empty) {
        return Err(crate::messages::addon_send::Invalid(
            "Status mention needs the status message ID".into(),
        ));
    }
    let inner = Some(Box::new(proto::message::FutureProofMessage {
        message: Some(Box::new(proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                key: Some(proto::MessageKey {
                    remote_jid: status_key.remote_jid.clone(),
                    from_me: status_key.from_me,
                    id: status_key.id.clone(),
                    participant: None,
                }),
                r#type: Some(proto::message::protocol_message::Type::StatusMentionMessage as i32),
                ..Default::default()
            })),
            ..Default::default()
        })),
    }));
    Ok(if is_group(target) {
        proto::Message {
            group_status_mention_message: inner,
            ..Default::default()
        }
    } else {
        proto::Message {
            status_mention_message: inner,
            ..Default::default()
        }
    })
}

/// Upstream's `getStatusMentionMetaAttrs`: the `<meta>` attribute of a
/// mention notice.
pub fn status_mention_meta_attrs(target: &str) -> (&'static str, &'static str) {
    if is_group(target) {
        ("is_group_status_mention", "true")
    } else {
        ("is_status_mention", "true")
    }
}

/// The kind upstream's `decodeMessageNode` gives a stanza, before decryption.
pub(crate) fn stanza_kind(node: &BinaryNode) -> Option<StatusKind> {
    let from = from(node)?;
    if is_status_broadcast(from) {
        Some(StatusKind::Personal)
    } else if node.tag != "status" {
        None
    } else if is_group(from) {
        Some(StatusKind::Group)
    } else if is_newsletter(from) {
        Some(StatusKind::Channel)
    } else {
        None
    }
}

/// What upstream puts on a received `WAMessage` about statuses:
/// `statusKind` and `isGroupStatus` (unset when absent).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_kind: Option<StatusKind>,
    /// A group status: a `<status>` stanza from a group, a group stanza with
    /// `<meta is_group_status="true">`, or a group status post in a group.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_group_status: bool,
}
impl StatusInfo {
    pub fn is_empty(&self) -> bool {
        self.status_kind.is_none() && !self.is_group_status
    }
    /// What the stanza says, before decryption.
    pub fn of_stanza(node: &BinaryNode) -> Self {
        Self {
            status_kind: stanza_kind(node),
            is_group_status: is_group_status_stanza(node),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Against upstream 7.3.1's own functions (`tests/fixtures/statuses.json`,
    //! `scripts/generate-status-fixtures.mjs`).
    use super::*;
    use crate::{
        binary::NodeContent,
        messages::{self, DecryptOptions, Decryptor},
        signal,
    };
    use prost::Message as _;
    use serde_json::Value;

    fn fixture() -> Value {
        serde_json::from_str(include_str!("../../tests/fixtures/statuses.json")).unwrap()
    }
    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }
    fn node(v: &Value) -> BinaryNode {
        let mut out = BinaryNode::new(v["tag"].as_str().unwrap());
        for (k, a) in v["attrs"].as_object().unwrap() {
            out.attrs.insert(k.clone(), a.as_str().unwrap().into());
        }
        out.content = match &v["content"] {
            Value::Array(children) => {
                Some(NodeContent::Children(children.iter().map(node).collect()))
            }
            Value::Object(bytes) => Some(NodeContent::Bytes(hex(bytes["bytes"].as_str().unwrap()))),
            _ => None,
        };
        out
    }
    fn message(v: &Value) -> proto::Message {
        proto::Message::decode(hex(v.as_str().unwrap()).as_slice()).unwrap()
    }

    #[test]
    fn session_scope_matches_upstream() {
        let modes = [
            StatusSessionMode::Disabled,
            StatusSessionMode::Receiver,
            StatusSessionMode::Sender,
            StatusSessionMode::Forced,
        ];
        for case in fixture()["scope"].as_array().unwrap() {
            let stanza = node(&case["stanza"]);
            for (mode, expected) in modes.iter().zip(case["modes"].as_array().unwrap()) {
                let scope = session_scope(&stanza, *mode);
                let expected = if expected == "status" {
                    Scope::Status
                } else {
                    Scope::Chat
                };
                assert_eq!(scope, expected, "{:?} in {mode:?}", stanza.attrs);
            }
        }
        for n in 0..4 {
            assert_eq!(StatusSessionMode::from_number(n).unwrap().as_number(), n);
        }
        assert_eq!(StatusSessionMode::from_number(4), None);
    }

    #[test]
    fn group_status_stanzas_match_upstream() {
        for case in fixture()["stanza"].as_array().unwrap() {
            let stanza = node(&case["stanza"]);
            assert_eq!(
                is_group_status_stanza(&stanza),
                case["group"].as_bool().unwrap(),
                "{stanza:?}"
            );
        }
    }

    #[test]
    fn wrappers_and_mentions_match_upstream() {
        let f = fixture();
        for case in f["wrapper"].as_array().unwrap() {
            let m = message(&case["message"]);
            assert_eq!(
                has_group_status_wrapper(Some(&m)),
                case["wrapper"].as_bool().unwrap()
            );
            assert_eq!(
                is_group_status_message(true, Some(&m)),
                case["flagged"].as_bool().unwrap()
            );
            assert_eq!(
                is_group_status_message(false, Some(&m)),
                case["unflagged"].as_bool().unwrap()
            );
        }
        assert!(!has_group_status_wrapper(None));
        for case in f["mention"].as_array().unwrap() {
            let found = status_mention(Some(&message(&case["message"])));
            let expected = &case["mention"];
            match found {
                None => assert!(expected.is_null(), "{expected}"),
                Some(found) => {
                    assert_eq!(found.status_id.as_deref(), expected["statusId"].as_str());
                    assert_eq!(
                        found.is_group_mention,
                        expected["isGroupMention"].as_bool().unwrap()
                    );
                    assert_eq!(
                        found.status_key.map(|k| k.encode_to_vec()),
                        expected["statusKey"].as_str().map(hex)
                    );
                }
            }
        }
        assert!(status_mention(None).is_none());
    }

    /// Decrypts nothing: plaintext needs no decryptor, and anything else finds
    /// no session (an empty sender-key part included).
    struct Plain;
    impl Decryptor for Plain {
        fn decrypt_direct(
            &self,
            _: &str,
            _: signal::direct::MessageType,
            _: &[u8],
        ) -> Result<Vec<u8>, messages::Error> {
            Err(messages::Error::Signal(signal::Error::NoSession))
        }
        fn decrypt_group(&self, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>, messages::Error> {
            Err(messages::Error::Signal(signal::Error::NoSession))
        }
        fn process_distribution(
            &self,
            _: &str,
            _: &proto::message::SenderKeyDistributionMessage,
        ) -> Result<(), messages::Error> {
            Ok(())
        }
    }

    fn decode_all(status_stanzas: bool) -> Vec<(Value, messages::Envelope)> {
        let f = fixture();
        let (me, lid) = (f["me"].as_str().unwrap(), f["meLid"].as_str().unwrap());
        f["decode"]
            .as_array()
            .unwrap()
            .iter()
            .map(|case| {
                let options = DecryptOptions {
                    status_mode: StatusSessionMode::Receiver,
                    status_stanzas,
                    ..Default::default()
                };
                let decrypted =
                    messages::decrypt_node_with(&node(&case["stanza"]), me, lid, &Plain, options)
                        .unwrap();
                (case.clone(), decrypted.envelope)
            })
            .collect()
    }

    /// `statusKind`, `isGroupStatus`, the key and the content of upstream's
    /// `decryptMessageNode`, with `Config::status_stanzas`.
    #[test]
    fn decoded_statuses_match_upstream() {
        for (case, envelope) in decode_all(true) {
            let id = case["key"]["id"].as_str().unwrap();
            let key = envelope.message.key.as_ref().unwrap();
            let meta = &envelope.key_metadata;
            assert_eq!(
                key.remote_jid.as_deref(),
                case["key"]["remoteJid"].as_str(),
                "{id}"
            );
            assert_eq!(key.from_me, case["key"]["fromMe"].as_bool(), "{id}");
            assert_eq!(
                key.participant.as_deref(),
                case["key"]["participant"].as_str(),
                "{id}"
            );
            assert_eq!(
                meta.remote_jid_alt.as_deref(),
                case["key"]["remoteJidAlt"].as_str(),
                "{id}"
            );
            assert_eq!(
                meta.participant_alt.as_deref(),
                case["key"]["participantAlt"].as_str(),
                "{id}"
            );
            assert_eq!(
                Some(meta.addressing_mode.as_str()),
                case["key"]["addressingMode"].as_str(),
                "{id}"
            );
            assert_eq!(
                envelope.status.status_kind.map(StatusKind::as_str),
                case["statusKind"].as_str(),
                "{id}"
            );
            assert_eq!(
                envelope.status.is_group_status,
                case["isGroupStatus"] == true,
                "{id}"
            );
            assert_eq!(
                envelope.message.message_stub_type.map(i64::from),
                case["stubType"].as_i64(),
                "{id}"
            );
            // The stub's text is the decryptor's own error.
            if id != "D17" {
                let parameters: Vec<String> = serde_json::from_value(
                    case["stubParameters"]
                        .clone()
                        .as_array()
                        .map_or(Value::Array(vec![]), |a| Value::Array(a.clone())),
                )
                .unwrap();
                assert_eq!(envelope.message.message_stub_parameters, parameters, "{id}");
            }
            assert_eq!(
                envelope.message.message.as_ref(),
                case["message"]
                    .as_str()
                    .map(|_| message(&case["message"]))
                    .as_ref(),
                "{id}"
            );
            // The JSON fields, as the event metadata writes them.
            let json = serde_json::to_value(messages::EnvelopeMetadata::from(&envelope)).unwrap();
            assert_eq!(
                json["status"]
                    .get("statusKind")
                    .cloned()
                    .unwrap_or(Value::Null),
                case["statusKind"],
                "{id}"
            );
            assert_eq!(
                json["status"]
                    .get("isGroupStatus")
                    .cloned()
                    .unwrap_or(Value::Null),
                case["isGroupStatus"],
                "{id}"
            );
        }
    }

    /// Without `Config::status_stanzas` only the two new fields differ from
    /// before: a broadcast keeps `remoteJidAlt` and the PN-only `fromMe`.
    #[test]
    fn flag_off_keeps_the_old_broadcast_keys() {
        let f = fixture();
        let me = f["me"].as_str().unwrap();
        for ((case, on), (_, off)) in decode_all(true).into_iter().zip(decode_all(false)) {
            let id = case["key"]["id"].as_str().unwrap();
            assert_eq!(on.status, off.status, "{id}");
            assert_eq!(on.message.message, off.message.message, "{id}");
            let broadcast = case["key"]["remoteJid"] == "status@broadcast";
            let (key_on, key_off) = (on.message.key.unwrap(), off.message.key.unwrap());
            if !broadcast {
                assert_eq!(key_on, key_off, "{id}");
                assert_eq!(on.key_metadata, off.key_metadata, "{id}");
                continue;
            }
            assert_eq!(off.key_metadata.participant_alt, None, "{id}");
            assert_eq!(
                off.key_metadata.remote_jid_alt, on.key_metadata.participant_alt,
                "{id}"
            );
            let participant = key_off.participant.as_deref().unwrap();
            assert_eq!(
                key_off.from_me,
                Some(crate::jid::are_same_user(participant, me)),
                "{id}"
            );
        }
        // The LID case is the one that differs.
        let d3 = decode_all(false)
            .into_iter()
            .find(|(c, _)| c["key"]["id"] == "D3")
            .unwrap()
            .1;
        assert_eq!(d3.message.key.unwrap().from_me, Some(false));
    }

    /// A decryptor without status sessions stops at the first part that
    /// needs one (upstream's `supportsStatusSessions`), and the stanza is
    /// NACKed 488, not delivered.
    #[test]
    fn a_decryptor_without_status_sessions_refuses_the_stanza() {
        let stanza = BinaryNode::new("status")
            .attr("from", "status@broadcast")
            .attr("participant", "200000000002:2@lid")
            .attr("id", "UNSUPPORTED")
            .attr("t", "1800000000")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("meta").attr("session_scope", "status"),
                BinaryNode::new("enc")
                    .attr("type", "pkmsg")
                    .with_content(NodeContent::Bytes(b"authored".to_vec())),
                BinaryNode::new("enc")
                    .attr("type", "skmsg")
                    .with_content(NodeContent::Bytes(b"authored failing group".to_vec())),
            ]));
        let options = DecryptOptions {
            status_mode: StatusSessionMode::Receiver,
            ..Default::default()
        };
        let decrypted =
            messages::decrypt_node_with(&stanza, "100@s.whatsapp.net", "900@lid", &Plain, options)
                .unwrap();
        assert_eq!(
            decrypted.envelope.message.message_stub_parameters,
            [messages::incoming::UNSUPPORTED_STATUS_SESSION]
        );
        let plan = messages::incoming::plan(&decrypted.envelope, &stanza, true, 1_800_000_000);
        assert_eq!(plan, messages::incoming::Plan::Drop { nack: Some(488) });
        // In chat scope the same decryptor is asked, and fails its own way.
        let decrypted = messages::decrypt_node_with(
            &stanza,
            "100@s.whatsapp.net",
            "900@lid",
            &Plain,
            DecryptOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decrypted.envelope.message.message_stub_parameters,
            [signal::Error::NoSession.to_string()]
        );
    }

    /// The durable inbox keeps `statusKind` and `isGroupStatus` for a
    /// replay, and still reads rows written before they existed.
    #[test]
    fn the_inbox_keeps_the_status_fields() {
        let stanza = BinaryNode::new("status")
            .attr("from", "120363000000000001@g.us")
            .attr("participant", "200000000002:2@lid")
            .attr("id", "KEPT")
            .attr("t", "1800000000");
        let mut envelope = messages::decode_node(&stanza, "100@s.whatsapp.net", "900@lid").unwrap();
        assert_eq!(
            envelope.status,
            StatusInfo {
                status_kind: Some(StatusKind::Group),
                is_group_status: true
            }
        );
        let data = messages::inbox::encode(&stanza, &envelope, &[]).unwrap();
        let (_, replayed, _) = messages::inbox::decode(&data).unwrap();
        assert_eq!(replayed.status, envelope.status);
        // A row of a build without the fields.
        envelope.status = StatusInfo::default();
        let mut row: Value =
            serde_json::from_slice(&messages::inbox::encode(&stanza, &envelope, &[]).unwrap())
                .unwrap();
        assert!(row["metadata"].get("status").is_none());
        row["metadata"].as_object_mut().unwrap().remove("status");
        let (_, old, _) = messages::inbox::decode(&serde_json::to_vec(&row).unwrap()).unwrap();
        assert_eq!(old.status, StatusInfo::default());
    }

    /// A placeholder the phone fills keeps `statusKind`, not `isGroupStatus`,
    /// as upstream caches only the first with it.
    #[test]
    fn a_restored_placeholder_keeps_the_status_kind() {
        let stanza = BinaryNode::new("status")
            .attr("from", "120363000000000001@g.us")
            .attr("participant", "200000000002:2@lid")
            .attr("id", "PLACEHOLDER")
            .attr("t", "1800000000");
        let cached = messages::decode_node(&stanza, "100@s.whatsapp.net", "900@lid").unwrap();
        assert!(cached.status.is_group_status);
        let (_, metadata) =
            messages::protocol::restore_placeholder(proto::WebMessageInfo::default(), Some(cached));
        assert_eq!(
            metadata.unwrap().status,
            StatusInfo {
                status_kind: Some(StatusKind::Group),
                is_group_status: false
            }
        );
    }
}
