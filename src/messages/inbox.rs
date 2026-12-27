//! Rust-only: what the durable inbox keeps for a received stanza
//! (DURABLE_INBOX.md). It holds what delivery needs: the stanza without its
//! ciphertext, and the decrypted envelope.
use super::{Envelope, EnvelopeMetadata, Error};
use crate::{
    binary::{self, BinaryNode, NodeContent},
    proto,
};
use prost::Message as _;
use serde::{Deserialize, Serialize};

/// The id a kept message is confirmed by: the key the caller is given.
pub fn key_id(key: &proto::MessageKey) -> String {
    format!(
        "{}|{}|{}|{}",
        key.remote_jid.as_deref().unwrap_or(""),
        key.participant.as_deref().unwrap_or(""),
        key.id.as_deref().unwrap_or(""),
        key.from_me.unwrap_or(false)
    )
}

#[derive(Serialize, Deserialize)]
struct Kept {
    /// The stanza, encoded, with the bytes of its `enc` and `plaintext` parts removed.
    #[serde(with = "crate::serialization::bytes")]
    node: Vec<u8>,
    /// The envelope's `WebMessageInfo`, as protobuf.
    #[serde(with = "crate::serialization::bytes")]
    message: Vec<u8>,
    metadata: EnvelopeMetadata,
    /// Each decrypted `Message` protobuf as the sender encoded it, for
    /// callers that keep them (`Event::RawMessage`).
    #[serde(default)]
    raw: Vec<String>,
}

fn without_ciphertext(node: &BinaryNode) -> BinaryNode {
    let mut node = node.clone();
    if let Some(NodeContent::Children(children)) = &mut node.content {
        for child in children {
            if child.tag == "enc" || child.tag == "plaintext" {
                child.content = None;
            }
        }
    }
    node
}

pub(crate) fn encode(
    node: &BinaryNode,
    envelope: &Envelope,
    raw: &[Vec<u8>],
) -> Result<Vec<u8>, Error> {
    use base64::Engine as _;
    let kept = Kept {
        raw: raw
            .iter()
            .map(|r| base64::engine::general_purpose::STANDARD.encode(r))
            .collect(),
        node: binary::encode(&without_ciphertext(node))
            .map_err(|_| Error::Envelope("could not encode an inbox row"))?,
        message: envelope.message.encode_to_vec(),
        metadata: EnvelopeMetadata::from(envelope),
    };
    serde_json::to_vec(&kept).map_err(|_| Error::Envelope("could not encode an inbox row"))
}

/// The stanza, envelope and raw payloads a kept row holds.
pub(crate) fn decode(data: &[u8]) -> Result<(BinaryNode, Envelope, Vec<Vec<u8>>), Error> {
    use base64::Engine as _;
    let kept: Kept =
        serde_json::from_slice(data).map_err(|_| Error::Envelope("unreadable inbox row"))?;
    let node = binary::decode(&kept.node).map_err(|_| Error::Envelope("unreadable inbox row"))?;
    let raw = kept
        .raw
        .iter()
        .map(|r| base64::engine::general_purpose::STANDARD.decode(r))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| Error::Envelope("unreadable inbox row"))?;
    let metadata = kept.metadata;
    let envelope = Envelope {
        message: proto::WebMessageInfo::decode(kept.message.as_slice())?,
        key_metadata: metadata.key_metadata,
        category: metadata.category,
        retry_count: metadata.retry_count,
        author: metadata.author,
        sender: metadata.sender,
        protobuf: metadata.protobuf,
        status: metadata.status,
    };
    Ok((node, envelope, raw))
}
