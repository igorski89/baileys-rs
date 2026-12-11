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
        let jid = user
            .attrs
            .get("jid")
            .filter(|jid| Jid::parse(jid).is_some())
            .ok_or(Error::Address)?
            .clone();
        bundles.push(SessionBundle {
            jid,
            bundle: bundle(user, user)?,
        });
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
    let (bundles, refused) = parse_session_bundles(node)?;
    let count = bundles.len();
    for item in bundles {
        repository.inject_session(&item.jid, &item.bundle)?;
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
