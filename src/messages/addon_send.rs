//! Add-ons this account sends with a parent message's secret, ported from
//! upstream 7.3.1's `Utils/message-addon-send.ts` (34ec72ed: poll votes and
//! event answers) and the send half of `Utils/group-history.ts` (28914faf:
//! poll add-option). The socket finds the parent's secret and the two JIDs
//! the encryption is bound to (`Socket::send_message`); these build the
//! messages. The IV, the time and the add-option's own secret are passed
//! in, so a test can fix them.
use super::secret_crypto::{self, AddonPair, UseCase};
use crate::{binary::BinaryNode, crypto, jid, proto, relay};
use prost::Message as _;

/// An add-on the caller asked for that upstream refuses with a 400; the
/// text is upstream's.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Invalid(pub String);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Invalid(#[from] Invalid),
    #[error(transparent)]
    Crypto(#[from] secret_crypto::Error),
}
impl Error {
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Invalid(_) => Some(400),
            Self::Crypto(_) => None,
        }
    }
}
fn invalid(text: impl Into<String>) -> Error {
    Error::Invalid(Invalid(text.into()))
}

/// The two JIDs an add-on's encryption is bound to (upstream's
/// `AddonJidPair`); they are normalized before use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddonJids {
    pub original_sender: String,
    pub addon_sender: String,
}

/// A chosen poll option: its name, or the 32-byte hash an image option goes by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VoteOption {
    Name(String),
    Hash(Vec<u8>),
}

/// An answer to an event invitation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventAnswer {
    Going,
    NotGoing,
    Maybe,
}
impl EventAnswer {
    /// Upstream's names: `going`, `notGoing`, `maybe`.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "going" => Some(Self::Going),
            "notGoing" => Some(Self::NotGoing),
            "maybe" => Some(Self::Maybe),
            _ => None,
        }
    }
    fn wire(self) -> i32 {
        use proto::message::event_response_message::EventResponseType as T;
        match self {
            Self::Going => T::Going as i32,
            Self::NotGoing => T::NotGoing as i32,
            Self::Maybe => T::Maybe as i32,
        }
    }
}

/// Only the fields a key has on the wire (upstream's `toWireKey`): `fromMe`
/// always, `participant` only when set and not empty.
pub fn wire_key(key: &proto::MessageKey) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: key.remote_jid.clone(),
        from_me: Some(key.from_me == Some(true)),
        id: key.id.clone(),
        participant: key.participant.clone().filter(|p| !p.is_empty()),
    }
}

fn encrypt(
    plaintext: &[u8],
    key: &proto::MessageKey,
    secret: &[u8],
    jids: &AddonJids,
    use_case: UseCase,
    iv: &[u8; 12],
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let Some(id) = key.id.as_deref().filter(|id| !id.is_empty()) else {
        return Err(invalid(format!(
            "{} requires the ID of the message it answers",
            use_case.as_str()
        )));
    };
    let original_sender = jid::normalized_user(&jids.original_sender);
    let addon_sender = jid::normalized_user(&jids.addon_sender);
    let payload = secret_crypto::encrypt_addon(
        plaintext,
        secret,
        iv,
        id,
        AddonPair {
            original_sender: &original_sender,
            addon_sender: &addon_sender,
        },
        use_case,
    )?;
    Ok((payload, iv.to_vec()))
}

/// Upstream's `buildPollVoteMessage`: the chosen options' hashes (each once,
/// in the order first chosen) encrypted as a Poll Vote. An empty list
/// removes the vote.
pub fn poll_vote_message(
    key: &proto::MessageKey,
    selected: Option<&[VoteOption]>,
    secret: &[u8],
    jids: &AddonJids,
    iv: &[u8; 12],
    now_ms: i64,
) -> Result<proto::Message, Error> {
    let Some(selected) = selected else {
        return Err(invalid(
            "pollVote.selectedOptions must be an array; pass an empty one to remove the vote",
        ));
    };
    let mut hashes: Vec<Vec<u8>> = vec![];
    for option in selected {
        let hash = match option {
            VoteOption::Name(name) if !name.is_empty() => crypto::sha256(name.as_bytes()).to_vec(),
            VoteOption::Hash(hash) if hash.len() == 32 => hash.clone(),
            _ => {
                return Err(invalid(
                    "Each poll vote option must be an option name or its 32 byte hash",
                ));
            }
        };
        if !hashes.contains(&hash) {
            hashes.push(hash);
        }
    }
    let plaintext = proto::message::PollVoteMessage {
        selected_options: hashes,
    }
    .encode_to_vec();
    let (enc_payload, enc_iv) = encrypt(&plaintext, key, secret, jids, UseCase::PollVote, iv)?;
    Ok(proto::Message {
        poll_update_message: Some(proto::message::PollUpdateMessage {
            poll_creation_message_key: Some(wire_key(key)),
            vote: Some(proto::message::PollEncValue {
                enc_payload: Some(enc_payload),
                enc_iv: Some(enc_iv),
            }),
            sender_timestamp_ms: Some(now_ms),
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Upstream's `buildEventResponseMessage`: the answer (`going`, `notGoing`
/// or `maybe`), the time and the number of extra guests, encrypted as an
/// Event Response. Both are checked here, after the secret was found, as
/// upstream checks them.
pub fn event_response_message(
    key: &proto::MessageKey,
    response: &str,
    extra_guest_count: Option<f64>,
    secret: &[u8],
    jids: &AddonJids,
    iv: &[u8; 12],
    now_ms: i64,
) -> Result<proto::Message, Error> {
    let Some(answer) = EventAnswer::from_name(response) else {
        return Err(invalid(
            "eventResponse.response must be going, notGoing or maybe",
        ));
    };
    if extra_guest_count.is_some_and(|n| !n.is_finite() || n.fract() != 0.0 || n < 0.0) {
        return Err(invalid(
            "eventResponse.extraGuestCount must be a whole number, 0 or more",
        ));
    }
    let plaintext = proto::message::EventResponseMessage {
        response: Some(answer.wire()),
        timestamp_ms: Some(now_ms),
        // protobufjs writes an int32 as `value | 0`.
        extra_guest_count: extra_guest_count.map(|n| (n as i64) as i32),
    }
    .encode_to_vec();
    let (enc_payload, enc_iv) = encrypt(&plaintext, key, secret, jids, UseCase::EventResponse, iv)?;
    Ok(proto::Message {
        enc_event_response_message: Some(proto::message::EncEventResponseMessage {
            event_creation_message_key: Some(wire_key(key)),
            enc_payload: Some(enc_payload),
            enc_iv: Some(enc_iv),
        }),
        ..Default::default()
    })
}

/// `secretEncType` of a poll option addition (upstream's
/// `SECRET_ENC_TYPE.POLL_ADD_OPTION`).
pub const POLL_ADD_OPTION_SECRET_ENC_TYPE: i32 = 5;

/// Upstream's `buildPollAddOptionMessage`: a `Message` holding only
/// `pollAddOptionMessage` (field 121, the poll's key as given and the
/// option's name), encrypted as a Poll Add Option, with a new secret of its
/// own and its association to the poll.
pub fn poll_add_option_message(
    key: &proto::MessageKey,
    option_name: &str,
    secret: &[u8],
    jids: &AddonJids,
    iv: &[u8; 12],
    own_secret: Vec<u8>,
) -> Result<proto::Message, Error> {
    if key.id.as_deref().is_none_or(str::is_empty) {
        return Err(invalid("Poll add-option requires the poll message ID"));
    }
    if option_name.is_empty() {
        return Err(invalid("Poll add-option requires an option name"));
    }
    let plaintext = proto::Message {
        poll_add_option_message: Some(Box::new(proto::message::PollAddOptionMessage {
            poll_creation_message_key: Some(key.clone()),
            add_option: Some(proto::message::poll_creation_message::Option {
                option_name: Some(option_name.to_owned()),
                ..Default::default()
            }),
            metadata: None,
        })),
        ..Default::default()
    }
    .encode_to_vec();
    let (enc_payload, enc_iv) = encrypt(&plaintext, key, secret, jids, UseCase::PollAddOption, iv)?;
    Ok(proto::Message {
        secret_encrypted_message: Some(proto::message::SecretEncryptedMessage {
            target_message_key: Some(key.clone()),
            enc_payload: Some(enc_payload),
            enc_iv: Some(enc_iv),
            secret_enc_type: Some(POLL_ADD_OPTION_SECRET_ENC_TYPE),
            ..Default::default()
        }),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(own_secret),
            message_association: Some(proto::MessageAssociation {
                association_type: Some(
                    proto::message_association::AssociationType::PollAddOption as i32,
                ),
                parent_message_key: Some(key.clone()),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn is_poll_add_option(message: Option<&proto::Message>) -> bool {
    relay::normalize(message)
        .and_then(|m| m.secret_encrypted_message.as_ref())
        .is_some_and(|s| s.secret_enc_type == Some(POLL_ADD_OPTION_SECRET_ENC_TYPE))
}

/// The `<meta>` attributes upstream's `getAddonMetaAttrs` derives from the
/// message (a vote, an event and its answer or edit, a comment, a poll edit,
/// an event invite; upstream master #3313, b864dc54), read from the message, so
/// a resend is marked as the first send was.
pub fn addon_meta_attrs(message: Option<&proto::Message>) -> Option<Vec<(&'static str, String)>> {
    use proto::message::secret_encrypted_message::SecretEncType;
    let content = relay::normalize(message)?;
    let pair = |name: &'static str, value: &str| Some(vec![(name, value.to_owned())]);
    if content
        .poll_update_message
        .as_ref()
        .is_some_and(|u| u.vote.is_some())
    {
        // WA Web only sends content_type for statuses, phones for every vote.
        return Some(vec![
            ("polltype", "vote".into()),
            ("content_type", "add_on".into()),
        ]);
    }
    if content.event_message.is_some() {
        return pair("event_type", "creation");
    }
    if content.enc_event_response_message.is_some() {
        return pair("event_type", "response");
    }
    if let Some(target) = content
        .enc_comment_message
        .as_ref()
        .and_then(|c| c.target_message_key.as_ref())
        && let Some(id) = target.id.as_deref().filter(|id| !id.is_empty())
        && let Some(author) = target
            .participant
            .as_deref()
            .filter(|p| crate::jid::Jid::parse(p).is_some_and(|j| j.is_lid_user()))
    {
        // The thread is only named together with the LID of its author.
        return Some(vec![
            ("thread_msg_id", id.to_owned()),
            ("thread_msg_sender_jid", author.to_owned()),
        ]);
    }
    let secret = content
        .secret_encrypted_message
        .as_ref()
        .and_then(|s| s.secret_enc_type);
    if secret == Some(SecretEncType::EventEdit as i32) {
        return pair("event_type", "edit");
    }
    if secret == Some(SecretEncType::PollEdit as i32) {
        return pair("polltype", "edit");
    }
    if content.event_invite_message.is_some() {
        return pair("context_source", "event_invitation");
    }
    None
}

/// The `<meta>` attributes of a poll option addition (upstream's
/// `getPollAddOptionMetaNode`).
pub fn poll_add_option_meta_attrs(
    message: Option<&proto::Message>,
) -> Option<Vec<(&'static str, &'static str)>> {
    is_poll_add_option(message).then(|| {
        vec![
            ("message_association_type", "poll_add_option"),
            ("polltype", "add_option"),
        ]
    })
}

/// Set `attrs` on the stanza's first `<meta>`, or add a `<meta>` with them,
/// as upstream merges add-on and status markers into the stanza.
pub fn merge_meta(content: &mut Vec<BinaryNode>, attrs: &[(&str, &str)]) {
    match content.iter_mut().find(|node| node.tag == "meta") {
        Some(meta) => {
            for (name, value) in attrs {
                meta.attrs.insert((*name).into(), (*value).into());
            }
        }
        None => {
            let mut meta = BinaryNode::new("meta");
            for (name, value) in attrs {
                meta = meta.attr(*name, *value);
            }
            content.push(meta);
        }
    }
}
