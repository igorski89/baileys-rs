use super::{
    Error, device_sent_message, enc_media_type, encode_device_identity, encode_newsletter_message,
    is_own_device, message_type, normalize,
};
use crate::{
    binary::{BinaryNode, NodeContent},
    devices::Device,
    jid::{self, Jid},
    proto, reporting,
};
use indexmap::IndexMap;
pub struct RetryDistribution {
    pub bytes: Option<Vec<u8>>,
    pub warning: Option<crate::signal::Error>,
}
pub trait SenderKeys {
    fn has_sender_key(
        &self,
        name: &crate::signal::SenderKeyName,
    ) -> Result<bool, crate::signal::Error>;
    fn distribution(
        &self,
        name: &crate::signal::SenderKeyName,
    ) -> Result<Vec<u8>, crate::signal::Error>;
}
impl SenderKeys for crate::signal::group::Repository {
    fn has_sender_key(
        &self,
        name: &crate::signal::SenderKeyName,
    ) -> Result<bool, crate::signal::Error> {
        self.has_sender_key(name)
    }
    fn distribution(
        &self,
        name: &crate::signal::SenderKeyName,
    ) -> Result<Vec<u8>, crate::signal::Error> {
        self.distribution(name)
    }
}
/// Prefer an existing LID sender key. A distribution failure sends the retry
/// without SKDM, rather than falling back to a different sender identity.
pub fn retry_distribution(
    repository: &impl SenderKeys,
    destination: &str,
    me: &str,
    me_lid: Option<&str>,
) -> Result<RetryDistribution, Error> {
    let destination_jid = Jid::parse(destination).ok_or(Error::Recipient)?;
    if destination_jid.is_group() || destination == jid::STORIES_JID {
        for sender in me_lid
            .filter(|s| !s.is_empty())
            .into_iter()
            .chain(std::iter::once(me))
        {
            let name = crate::signal::SenderKeyName::new(destination, sender)?;
            if repository.has_sender_key(&name)? {
                return Ok(match repository.distribution(&name) {
                    Ok(bytes) => RetryDistribution {
                        bytes: Some(bytes),
                        warning: None,
                    },
                    Err(error) => RetryDistribution {
                        bytes: None,
                        warning: Some(error),
                    },
                });
            }
        }
    }
    Ok(RetryDistribution {
        bytes: None,
        warning: None,
    })
}

#[derive(Debug, Clone)]
pub struct Retry {
    pub jid: String,
    pub count: u32,
}
pub fn encrypt_retry(
    recipient: &Retry,
    payload: &proto::Message,
    attributes: &IndexMap<String, String>,
    repository: &impl super::Encryptor,
) -> Result<BinaryNode, Error> {
    retry_node(
        recipient,
        &crate::messages::encode(payload)?,
        attributes,
        repository,
    )
}
pub fn encrypt_retry_with_byte(
    recipient: &Retry,
    payload: &proto::Message,
    attributes: &IndexMap<String, String>,
    repository: &impl super::Encryptor,
    random_byte: u8,
) -> Result<BinaryNode, Error> {
    use prost::Message as _;
    retry_node(
        recipient,
        &crate::messages::pad_with_byte(&payload.encode_to_vec(), random_byte),
        attributes,
        repository,
    )
}
fn retry_node(
    recipient: &Retry,
    bytes: &[u8],
    attributes: &IndexMap<String, String>,
    repository: &impl super::Encryptor,
) -> Result<BinaryNode, Error> {
    let encrypted = repository.encrypt(&recipient.jid, bytes)?;
    let mut node = BinaryNode::new("enc")
        .attr("v", "2")
        .attr(
            "type",
            if encrypted.kind == crate::signal::direct::MessageType::PreKey {
                "pkmsg"
            } else {
                "msg"
            },
        )
        .attr("count", recipient.count.to_string());
    // As on the first send; a phash describes a fan-out, not a resend.
    for name in ["mediatype", "decrypt-fail"] {
        if let Some(value) = attributes.get(name) {
            node = node.attr(name, value);
        }
    }
    Ok(node.with_content(NodeContent::Bytes(encrypted.ciphertext)))
}
#[derive(Debug, Clone, Default)]
pub struct StanzaOptions {
    pub retry: Option<Retry>,
    pub additional_attributes: IndexMap<String, String>,
    pub additional_nodes: Vec<BinaryNode>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirectRecipients {
    pub all: Vec<String>,
    pub own: Vec<String>,
    pub other: Vec<String>,
}
/// Preserve device ordering and duplicates; skip only the exact sender device.
pub fn direct_recipients(
    devices: &[Device],
    me: &str,
    me_lid: Option<&str>,
) -> Result<DirectRecipients, Error> {
    let mut result = DirectRecipients::default();
    for device in devices {
        if device.jid == me || me_lid == Some(device.jid.as_str()) {
            continue;
        }
        let own = match Jid::parse(&device.jid) {
            Some(jid) => is_own_device(&jid, me, me_lid)?,
            None => false,
        };
        if own {
            result.own.push(device.jid.clone());
        } else {
            result.other.push(device.jid.clone());
        }
        result.all.push(device.jid.clone());
    }
    Ok(result)
}
/// Whether the content is view once media; a view once wrapper around anything
/// else does not count.
/// The message's own association (outside any wrapper) is an HD image copy.
fn is_hd_image_child(message: &proto::Message) -> bool {
    message
        .message_context_info
        .as_ref()
        .and_then(|c| c.message_association.as_ref())
        .and_then(|a| a.association_type)
        == Some(proto::message_association::AssociationType::HdImageDualUpload as i32)
}
fn is_view_once_media(message: &proto::Message) -> bool {
    let inner = message
        .ephemeral_message
        .as_ref()
        .and_then(|wrapper| wrapper.message.as_deref())
        .unwrap_or(message);
    inner
        .view_once_message
        .as_deref()
        .or(inner.view_once_message_v2.as_deref())
        .or(inner.view_once_message_v2_extension.as_deref())
        .and_then(|wrapper| wrapper.message.as_deref())
        .is_some_and(|m| {
            m.image_message.is_some()
                || m.video_message.is_some()
                || m.ptv_message.is_some()
                || m.audio_message.is_some()
        })
}
/// Whether a recipient that cannot decrypt the message should hide it instead
/// of showing "waiting for this message", as WhatsApp Web (upstream 7.2.1, #3027).
fn hides_decrypt_failure(message: &proto::Message) -> bool {
    use proto::message::{
        protocol_message::Type as Protocol, secret_encrypted_message::SecretEncType,
    };
    let Some(m) = normalize(Some(message)) else {
        return false;
    };
    let welcome = Some(Protocol::RequestWelcomeMessage as i32);
    m.reaction_message.is_some()
        || m.enc_reaction_message.is_some()
        || m.poll_update_message
            .as_ref()
            .is_some_and(|update| update.vote.is_some())
        || m.keep_in_chat_message.is_some()
        || m.edited_message.is_some()
        || m.pin_in_chat_message.is_some()
        || m.bot_invoke_message
            .as_ref()
            .and_then(|bot| bot.message.as_ref()?.protocol_message.as_ref())
            .is_some_and(|protocol| protocol.r#type == welcome)
        || m.enc_event_response_message.is_some()
        || m.secret_encrypted_message.as_ref().is_some_and(|secret| {
            [
                SecretEncType::EventEdit,
                SecretEncType::MessageEdit,
                // Upstream master #3313 (b864dc54).
                SecretEncType::PollAddOption,
                SecretEncType::PollEdit,
            ]
            .iter()
                .any(|kind| secret.secret_enc_type == Some(*kind as i32))
        })
        || m.message_history_notice.is_some()
        // Upstream master #3275: a scheduled message's encrypted placeholder.
        || m.conditional_reveal_message.is_some()
        || m.status_notification_message.is_some()
        || m.protocol_message.as_ref().is_some_and(|protocol| {
            protocol.edited_message.is_some()
                || protocol.r#type == welcome
                || [
                    Protocol::EphemeralSyncResponse,
                    Protocol::GroupMemberLabelChange,
                    // Upstream master #3275.
                    Protocol::MessageUnschedule,
                    // Upstream master #3313 (b864dc54).
                    Protocol::AiMetadataOperation,
                    Protocol::GroupRootKeyRequest,
                    Protocol::MembershipFormKeyFingerprintVerification,
                    Protocol::GroupRootKeyShare,
                ]
                .iter()
                .any(|kind| protocol.r#type == Some(*kind as i32))
        })
}
/// The attributes a message gives each of its `<enc>` nodes.
pub fn encrypted_attributes(message: &proto::Message) -> IndexMap<String, String> {
    let mut attributes = IndexMap::new();
    let media = enc_media_type(message);
    if !media.is_empty() {
        attributes.insert("mediatype".into(), media.into());
    }
    if hides_decrypt_failure(message) {
        attributes.insert("decrypt-fail".into(), "hide".into());
    }
    attributes
}
pub fn is_one_to_one(destination: &str, options: &StanzaOptions) -> Result<bool, Error> {
    let jid = Jid::parse(destination).ok_or(Error::Recipient)?;
    Ok(!jid.is_group()
        && destination != jid::STORIES_JID
        && !jid.is_newsletter()
        && options.retry.is_none()
        && options
            .additional_attributes
            .get("category")
            .is_none_or(|s| s != "peer"))
}
/// Group retries include a current SKDM when available. Own-device retries wrap the
/// payload in DSM without copying root context, matching the source retry path.
/// Whether the first send went pairwise (a `<participants>` fan-out) rather
/// than with the group sender key: always outside groups and status, and for
/// group history bundles. Upstream 7.3.0 also counts status reactions, which
/// this function leaves to the caller: the socket sends them pairwise and
/// passes that to [`retry_payload_with`].
pub fn retry_is_pairwise(destination: &str, message: &proto::Message) -> Result<bool, Error> {
    let destination_jid = Jid::parse(destination).ok_or(Error::Recipient)?;
    let group = destination_jid.is_group() || destination == jid::STORIES_JID;
    Ok(!group
        || crate::relay::normalize(Some(message))
            .is_some_and(|m| m.message_history_bundle.is_some()))
}
/// The message a resend encrypts for `recipient` (upstream 7.3.0: 646df47e,
/// 23a65ec4, 535baf0d). It goes through the patch hook as the first send
/// did: our own device's copy of a pairwise send is wrapped before the hook
/// sees it, and the hook gets the requester as recipient only for a pairwise
/// send. `distribution` is added only to a sender-key send's resend.
pub fn retry_payload(
    destination: &str,
    message: &proto::Message,
    recipient: &str,
    me: &str,
    me_lid: Option<&str>,
    distribution: Option<&[u8]>,
    patch: &crate::relay::MessagePatch,
) -> Result<proto::Message, Error> {
    let pairwise = retry_is_pairwise(destination, message)?;
    retry_payload_with(
        destination,
        message,
        recipient,
        me,
        me_lid,
        distribution,
        patch,
        pairwise,
    )
}
/// [`retry_payload`] with the caller saying whether the first send went
/// pairwise (a status reaction sent pairwise did, upstream 7.3.1's 64e06c65).
#[allow(clippy::too_many_arguments)]
pub fn retry_payload_with(
    destination: &str,
    message: &proto::Message,
    recipient: &str,
    me: &str,
    me_lid: Option<&str>,
    distribution: Option<&[u8]>,
    patch: &crate::relay::MessagePatch,
    pairwise: bool,
) -> Result<proto::Message, Error> {
    let target = Jid::parse(recipient).ok_or(Error::Recipient)?;
    let is_me = is_own_device(&target, me, me_lid)?;
    let wrap_before = is_me && pairwise;
    let input = if wrap_before {
        device_sent_message(destination, message)
    } else {
        message.clone()
    };
    let recipients = [recipient.to_owned()];
    let patched = match patch.apply(&input, pairwise.then_some(&recipients[..]))? {
        crate::relay::Patch::Shared(message) => *message,
        crate::relay::Patch::PerRecipient(messages) => messages
            .into_iter()
            .find(|m| m.recipient_jid.as_deref() == Some(recipient))
            .map(|m| m.message)
            .ok_or_else(|| {
                Error::Patch(
                    "patchMessageBeforeSending returned no message for the device that asked for a resend"
                        .into(),
                )
            })?,
    };
    let mut payload = patched;
    if !pairwise && let Some(distribution) = distribution {
        payload.sender_key_distribution_message =
            Some(proto::message::SenderKeyDistributionMessage {
                group_id: Some(destination.into()),
                axolotl_sender_key_distribution_message: Some(distribution.to_vec()),
            });
    }
    if is_me && !wrap_before {
        payload = device_sent_message(destination, &payload);
    }
    Ok(payload)
}
pub struct Stanza<'a> {
    pub destination: &'a str,
    pub id: &'a str,
    pub message: &'a proto::Message,
    pub me: &'a str,
    pub me_lid: Option<&'a str>,
    pub options: &'a StanzaOptions,
    pub content: Vec<BinaryNode>,
    pub participants: Vec<BinaryNode>,
    pub include_device_identity: bool,
    pub account: Option<&'a proto::AdvSignedDeviceIdentity>,
    /// Message after patching and the independently padded bytes used for reporting.
    pub reporting: Option<(&'a proto::Message, &'a [u8])>,
    /// Already resolved and expiry-checked peer token; issuance is a separate step.
    pub privacy_token: Option<&'a [u8]>,
    pub privacy_token_on_1_to_1: bool,
    /// Upstream master #2438: the `<cstoken>` to send when no `<tctoken>`
    /// goes (AB prop 24941), already checked for the recipient.
    pub cstoken: Option<Vec<u8>>,
}
#[derive(Debug)]
pub struct Assembled {
    pub node: BinaryNode,
    pub reporting_error: Option<reporting::Error>,
}
/// Assemble the encrypted relay tail. Fanout and cipher work must run before this call.
pub fn assemble(mut input: Stanza<'_>) -> Result<Assembled, Error> {
    let destination = Jid::parse(input.destination).ok_or(Error::Recipient)?;
    if destination.is_newsletter() {
        return Err(Error::Recipient);
    }
    let mut attrs = input.options.additional_attributes.clone();
    if input.options.retry.is_some()
        && !destination.is_group()
        && input.destination != jid::STORIES_JID
    {
        attrs.insert("device_fanout".into(), "false".into());
    }
    if !input.participants.is_empty() {
        if attrs.get("category").is_some_and(|s| s == "peer") {
            if let Some(peer) = input.participants[0].all_children().first() {
                input.content.push(peer.clone());
            }
        } else {
            input.content.push(
                BinaryNode::new("participants")
                    .with_content(NodeContent::Children(input.participants)),
            );
        }
    }
    // WhatsApp Web marks view once media on the stanza too (upstream 7.2.0, #3026).
    if is_view_once_media(input.message) {
        input
            .content
            .insert(0, BinaryNode::new("meta").attr("view_once", "true"));
    }
    // Upstream 7.3.1 (7.1.1 row 12): an HD image copy is marked on the
    // stanza, ahead of the view once mark; read from the message, so a
    // resend is marked too.
    if is_hd_image_child(input.message) {
        input.content.insert(
            0,
            BinaryNode::new("meta").attr("message_association_type", "hd_image_dual_upload"),
        );
    }
    let mut node = BinaryNode::new("message")
        .attr("id", input.id)
        .attr("to", input.destination)
        .attr("type", message_type(Some(input.message)));
    node.attrs.extend(attrs);
    if let Some(retry) = &input.options.retry {
        let retry_jid = Jid::parse(&retry.jid).ok_or(Error::Recipient)?;
        // Upstream 7.3.0 (9cb5a16c): a status resend is addressed like a
        // group one, to status@broadcast with the device as participant.
        if destination.is_group() || input.destination == jid::STORIES_JID {
            node.attrs.insert("to".into(), input.destination.into());
            node.attrs.insert("participant".into(), retry.jid.clone());
        } else {
            node.attrs.insert("to".into(), retry.jid.clone());
            // Our other devices learn the chat from `recipient`, whether they are
            // addressed by number or LID.
            if is_own_device(&retry_jid, input.me, input.me_lid)? {
                node.attrs
                    .insert("recipient".into(), input.destination.into());
            }
        }
    } else {
        node.attrs.insert("to".into(), input.destination.into());
    }
    // Rust-only: a retry resend names our device only with a pkmsg (the
    // caller decides), as other sends do; see `socket::relay`.
    if input.include_device_identity {
        input.content.push(
            BinaryNode::new("device-identity").with_content(NodeContent::Bytes(
                encode_device_identity(input.account.ok_or(Error::Identity)?, true),
            )),
        );
    }
    let mut reporting_error = None;
    if !destination.is_newsletter()
        && input.options.retry.is_none()
        && let Some((message, bytes)) = input.reporting
        && reporting::should_include_token(message)
    {
        let key = proto::MessageKey {
            remote_jid: Some(input.destination.into()),
            from_me: Some(true),
            id: Some(input.id.into()),
            participant: None,
        };
        match reporting::message_token(bytes, message, &key) {
            Ok(Some(report)) => input.content.push(report),
            Ok(None) => (),
            Err(error) => reporting_error = Some(error),
        }
    }
    if input.privacy_token_on_1_to_1
        && is_one_to_one(input.destination, input.options)?
        && let Some(token) = input.privacy_token.filter(|t| !t.is_empty())
    {
        input
            .content
            .push(BinaryNode::new("tctoken").with_content(NodeContent::Bytes(token.to_vec())));
    } else if let Some(cstoken) = input.cstoken.take()
        && is_one_to_one(input.destination, input.options)?
        && !input
            .options
            .additional_nodes
            .iter()
            .any(|n| n.tag == "tctoken" || n.tag == "cstoken")
    {
        input
            .content
            .push(BinaryNode::new("cstoken").with_content(NodeContent::Bytes(cstoken)));
    }
    input.content.extend(input.options.additional_nodes.clone());
    node.content = Some(NodeContent::Children(input.content));
    Ok(Assembled {
        node,
        reporting_error,
    })
}
/// Newsletter relay returns early upstream: plaintext is unpadded; supplemental
/// nodes, reporting and identity nodes are omitted, and `to` overrides are retained.
pub fn newsletter_stanza(
    destination: &str,
    id: &str,
    original: &proto::Message,
    patched: &proto::Message,
    options: &StanzaOptions,
) -> Result<BinaryNode, Error> {
    if !Jid::parse(destination).is_some_and(|j| j.is_newsletter()) {
        return Err(Error::Recipient);
    }
    if let Some(retry) = &options.retry {
        Jid::parse(&retry.jid).ok_or(Error::Recipient)?;
    }
    let mut node = BinaryNode::new("message")
        .attr("to", destination)
        .attr("id", id)
        .attr("type", message_type(Some(original)));
    node.attrs.extend(options.additional_attributes.clone());
    if options.retry.is_some() {
        node.attrs.insert("device_fanout".into(), "false".into());
    }
    Ok(node.with_content(NodeContent::Children(vec![
        BinaryNode::new("plaintext")
            .with_content(NodeContent::Bytes(encode_newsletter_message(patched))),
    ])))
}
