//! Secret-derived encrypted poll votes and event responses.
use super::{
    Error, KeyMetadata,
    secret_crypto::{self, AddonPair, UseCase},
};
use crate::{crypto, proto};
use prost::Message as _;
use zeroize::Zeroizing;
#[derive(Clone, Copy)]
pub struct PollContext<'a> {
    pub poll_creator_jid: &'a str,
    pub poll_msg_id: &'a str,
    pub poll_enc_key: &'a [u8],
    pub voter_jid: &'a str,
}
#[derive(Clone, Copy)]
pub struct EventContext<'a> {
    pub event_creator_jid: &'a str,
    pub event_msg_id: &'a str,
    pub event_enc_key: &'a [u8],
    pub responder_jid: &'a str,
}
impl std::fmt::Debug for PollContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollContext")
            .field("poll_creator_jid", &self.poll_creator_jid)
            .field("poll_msg_id", &self.poll_msg_id)
            .field("voter_jid", &self.voter_jid)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for EventContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventContext")
            .field("event_creator_jid", &self.event_creator_jid)
            .field("event_msg_id", &self.event_msg_id)
            .field("responder_jid", &self.responder_jid)
            .finish_non_exhaustive()
    }
}
/// 7.3.1's legacy wrappers (`decryptPollVote`/`decryptEventResponse` in
/// process-message.ts): [`secret_crypto::decrypt_addon`] with one candidate,
/// so a secret must be 32 bytes, the IV 12 and the payload at least 16.
fn decrypt(
    value: &proto::message::PollEncValue,
    secret: &[u8],
    id: &str,
    pair: AddonPair<'_>,
    use_case: UseCase,
) -> Result<Zeroizing<Vec<u8>>, Error> {
    let (payload, iv) = match use_case {
        UseCase::PollVote => (
            "missing encrypted vote payload",
            "missing encrypted vote IV",
        ),
        _ => (
            "missing encrypted response payload",
            "missing encrypted response IV",
        ),
    };
    let payload = value
        .enc_payload
        .as_deref()
        .ok_or(Error::Envelope(payload))?;
    let iv = value.enc_iv.as_deref().ok_or(Error::Envelope(iv))?;
    let (plaintext, _) = secret_crypto::decrypt_addon(payload, iv, secret, id, &[pair], use_case)?;
    Ok(plaintext)
}
/// Encrypt a vote as the voter's client does, with a random 12-byte IV;
/// the inverse of [`decrypt_poll_vote`]. Upstream has no counterpart.
pub fn encrypt_poll_vote(
    vote: &proto::message::PollVoteMessage,
    ctx: &PollContext<'_>,
) -> Result<proto::message::PollEncValue, Error> {
    let mut iv = vec![0; 12];
    getrandom::fill(&mut iv).map_err(|_| crypto::Error::Random)?;
    let plaintext = Zeroizing::new(vote.encode_to_vec());
    let payload = secret_crypto::encrypt_addon(
        &plaintext,
        ctx.poll_enc_key,
        &iv,
        ctx.poll_msg_id,
        AddonPair {
            original_sender: ctx.poll_creator_jid,
            addon_sender: ctx.voter_jid,
        },
        UseCase::PollVote,
    )?;
    Ok(proto::message::PollEncValue {
        enc_payload: Some(payload),
        enc_iv: Some(iv),
    })
}
pub fn decrypt_poll_vote(
    value: &proto::message::PollEncValue,
    ctx: &PollContext<'_>,
) -> Result<proto::message::PollVoteMessage, Error> {
    let bytes = decrypt(
        value,
        ctx.poll_enc_key,
        ctx.poll_msg_id,
        AddonPair {
            original_sender: ctx.poll_creator_jid,
            addon_sender: ctx.voter_jid,
        },
        UseCase::PollVote,
    )?;
    Ok(proto::message::PollVoteMessage::decode(bytes.as_slice())?)
}
pub fn decrypt_event_response(
    value: &proto::message::PollEncValue,
    ctx: &EventContext<'_>,
) -> Result<proto::message::EventResponseMessage, Error> {
    let bytes = decrypt(
        value,
        ctx.event_enc_key,
        ctx.event_msg_id,
        AddonPair {
            original_sender: ctx.event_creator_jid,
            addon_sender: ctx.responder_jid,
        },
        UseCase::EventResponse,
    )?;
    Ok(proto::message::EventResponseMessage::decode(
        bytes.as_slice(),
    )?)
}
/// Upstream author precedence, including runtime PN/LID alternate keys.
pub fn key_author(
    key: Option<&proto::MessageKey>,
    metadata: Option<&KeyMetadata>,
    me: &str,
) -> String {
    let Some(key) = key else {
        return String::new();
    };
    if key.from_me == Some(true) {
        return me.into();
    }
    metadata
        .and_then(|m| m.participant_alt.as_deref())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            metadata
                .and_then(|m| m.remote_jid_alt.as_deref())
                .filter(|s| !s.is_empty())
        })
        .or(key.participant.as_deref().filter(|s| !s.is_empty()))
        .or(key.remote_jid.as_deref())
        .unwrap_or("")
        .into()
}
#[derive(Debug, Clone, PartialEq)]
pub struct EventResponseUpdate {
    pub key: proto::MessageKey,
    pub event_response_message_key: proto::MessageKey,
    /// The runtime properties upstream's `eventResponseMessageKey` carries:
    /// a received response's key is the plain decoded key (`addressingMode`,
    /// the alternate JIDs, `device`); `None` for our own and for history.
    pub event_response_key_metadata: Option<super::KeyMetadata>,
    pub sender_timestamp_ms: Option<i64>,
    pub response: proto::message::EventResponseMessage,
}
