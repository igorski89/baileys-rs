//! Encrypt IQ and retry-receipt prekey bundle helpers.
use super::{
    Error,
    direct::{Bundle, PublicPreKey, Repository},
};
use crate::{
    binary::{BinaryNode, NodeContent},
    crypto,
    jid::Jid,
};
pub struct SessionBundle {
    pub jid: String,
    pub bundle: Bundle,
}
fn bytes(node: &BinaryNode, tag: &str, length: usize) -> Result<Vec<u8>, Error> {
    let value = node
        .child_buffer(tag)
        .filter(|b| b.len() == length)
        .ok_or(Error::Invalid)?;
    Ok(value.to_vec())
}
fn uint(node: &BinaryNode, tag: &str, length: usize) -> Result<u32, Error> {
    let bytes = bytes(node, tag, length)?;
    Ok(bytes.iter().fold(0, |n, b| (n << 8) | u32::from(*b)))
}
fn pre_key(node: &BinaryNode) -> Result<PublicPreKey, Error> {
    Ok(PublicPreKey {
        id: uint(node, "id", 3)?,
        public: crypto::signal_public_key(&bytes(node, "value", 32)?)?.to_vec(),
    })
}
fn bundle(node: &BinaryNode, registration: &BinaryNode) -> Result<Bundle, Error> {
    let signed = node.child("skey").ok_or(Error::Invalid)?;
    Ok(Bundle {
        registration_id: uint(registration, "registration", 4)?,
        identity: crypto::signal_public_key(&bytes(node, "identity", 32)?)?.to_vec(),
        signed: pre_key(signed)?,
        signature: bytes(signed, "signature", 64)?,
        pre_key: node.child("key").map(pre_key).transpose()?,
    })
}
/// The bundles of a pre-key fetch, and the first per-user `<error>`. As
/// upstream 7.2.1 (#3089) and WA Web, a refused user (e.g. a removed
/// companion) does not keep the others' bundles from being used.
pub fn parse_session_bundles(
    node: &BinaryNode,
) -> Result<(Vec<SessionBundle>, Option<Error>), Error> {
    let users: Vec<_> = node
        .child("list")
        .map(|n| n.children("user").collect())
        .unwrap_or_default();
    let mut first_error = None;
    let mut bundles = vec![];
    for user in users {
        if let Err(error) = user.assert_error_free() {
            first_error.get_or_insert(error.into());
            continue;
        }
        // Upstream master #3415 (55eea4a5, WAWebProcessKeyBundle): a bundle
        // that can't be used is reported like a refused user, after the others.
        let parsed = user
            .attrs
            .get("jid")
            .filter(|jid| Jid::parse(jid).is_some())
            .ok_or(Error::Address)
            .and_then(|jid| {
                Ok(SessionBundle {
                    jid: jid.clone(),
                    bundle: bundle(user, user)?,
                })
            });
        match parsed {
            Ok(parsed) => bundles.push(parsed),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    Ok((bundles, first_error))
}
/// A malformed/missing retry bundle is absent, matching upstream's extractor.
pub fn extract_retry_bundle(receipt: &BinaryNode) -> Option<Bundle> {
    let keys = receipt.child("keys")?;
    if keys.child_buffer("type") != Some([5].as_slice()) {
        return None;
    }
    bundle(keys, receipt).ok()
}
/// Inject every bundle of a pre-key fetch, then return the first refused
/// user's error, if any (upstream 7.2.1).
pub fn inject_session_bundles(node: &BinaryNode, repository: &Repository) -> Result<usize, Error> {
    inject_session_bundles_reporting(node, repository).0
}
/// [`inject_session_bundles`], also naming the devices that got a session.
/// A store that fails names none (upstream master #3458: then nobody knows
/// which devices have one).
pub fn inject_session_bundles_reporting(
    node: &BinaryNode,
    repository: &Repository,
) -> (Result<usize, Error>, Vec<String>) {
    let mut injected = vec![];
    let result = inject_reporting(node, repository, &mut injected);
    if matches!(result, Err(Error::Auth(_))) {
        injected.clear();
    }
    (result, injected)
}
fn inject_reporting(
    node: &BinaryNode,
    repository: &Repository,
    injected: &mut Vec<String>,
) -> Result<usize, Error> {
    let (bundles, mut refused) = parse_session_bundles(node)?;
    let mut count = 0;
    for item in bundles {
        match repository.inject_session(&item.jid, &item.bundle) {
            Ok(()) => {
                count += 1;
                injected.push(item.jid.clone());
            }
            // A store that can't save stops the setup (upstream 8387dc28).
            Err(error @ Error::Auth(_)) => return Err(error),
            // A bundle the session can't be built from leaves the others
            // (upstream 55eea4a5).
            Err(error) => {
                refused.get_or_insert(error);
            }
        }
    }
    match refused {
        Some(error) => Err(error),
        None => Ok(count),
    }
}
pub fn session_query(jids: &[String]) -> Result<BinaryNode, Error> {
    session_query_with_reason(jids, false)
}
pub fn session_query_with_reason(jids: &[String], force: bool) -> Result<BinaryNode, Error> {
    let users = jids
        .iter()
        .map(|jid| {
            Jid::parse(jid)
                .filter(|j| !j.user.is_empty())
                .ok_or(Error::Address)?;
            let mut user = BinaryNode::new("user").attr("jid", jid);
            if force {
                user = user.attr("reason", "identity");
            }
            Ok(user)
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(BinaryNode::new("iq")
        .attr("xmlns", "encrypt")
        .attr("type", "get")
        .attr("to", "@s.whatsapp.net")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("key").with_content(NodeContent::Children(users)),
        ])))
}

fn bytes_node(tag: &str, bytes: Vec<u8>) -> BinaryNode {
    BinaryNode::new(tag).with_content(NodeContent::Bytes(bytes))
}

/// Upstream's `xmppPreKey`: a one-time pre-key with its 3-byte ID.
pub fn pre_key_node(id: u32, public: &[u8]) -> BinaryNode {
    BinaryNode::new("key").with_content(NodeContent::Children(vec![
        bytes_node("id", id.to_be_bytes()[1..].to_vec()),
        bytes_node("value", public.to_vec()),
    ]))
}

/// Upstream's `xmppSignedPreKey`.
pub fn signed_pre_key_node(key: &crypto::SignedKeyPair) -> BinaryNode {
    BinaryNode::new("skey").with_content(NodeContent::Children(vec![
        bytes_node("id", key.key_id.to_be_bytes()[1..].to_vec()),
        bytes_node("value", key.key_pair.public.to_vec()),
        bytes_node("signature", key.signature.clone()),
    ]))
}

/// The pre-key upload IQ of upstream's `getNextPreKeysNode`: registration ID,
/// key bundle type 5, identity key, the one-time pre-keys and the signed one.
pub fn pre_key_upload(
    registration_id: u32,
    identity: &[u8],
    pre_keys: impl IntoIterator<Item = (u32, [u8; 32])>,
    signed: &crypto::SignedKeyPair,
) -> BinaryNode {
    let list = pre_keys
        .into_iter()
        .map(|(id, public)| pre_key_node(id, &public))
        .collect();
    BinaryNode::new("iq")
        .attr("to", crate::jid::S_WHATSAPP_NET)
        .attr("type", "set")
        .attr("xmlns", "encrypt")
        .with_content(NodeContent::Children(vec![
            bytes_node("registration", registration_id.to_be_bytes().to_vec()),
            bytes_node("type", vec![5]),
            bytes_node("identity", identity.to_vec()),
            BinaryNode::new("list").with_content(NodeContent::Children(list)),
            signed_pre_key_node(signed),
        ]))
}

/// An `encrypt` get IQ with one empty child: `digest` (upstream's
/// `digestKeyBundle`) or `count` (the pre-key count asked at login).
pub fn encrypt_get(child: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("to", crate::jid::S_WHATSAPP_NET)
        .attr("type", "get")
        .attr("xmlns", "encrypt")
        .with_content(NodeContent::Children(vec![BinaryNode::new(child)]))
}

/// Upstream's `rotateSignedPreKey` query, with the new signed pre-key.
pub fn rotate_signed_pre_key(key: &crypto::SignedKeyPair) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("to", crate::jid::S_WHATSAPP_NET)
        .attr("type", "set")
        .attr("xmlns", "encrypt")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("rotate")
                .with_content(NodeContent::Children(vec![signed_pre_key_node(key)])),
        ]))
}
