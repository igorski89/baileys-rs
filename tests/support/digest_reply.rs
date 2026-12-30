//! The server's answer to a key-bundle digest query
//! (WASmaxPreKeysFetchDigestRPC), for upstream master's #3397 check.
use baileys_rs::{
    auth::{Credentials, KeyCategory, KeyStore, KeyValue, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
};
use sha1::Digest as _;

fn bytes(tag: &str, content: Vec<u8>) -> BinaryNode {
    BinaryNode::new(tag).with_content(NodeContent::Bytes(content))
}

/// The keys the store holds under `ids`, hashed as the server does.
pub fn digest_hash(creds: &Credentials, store: &SqliteAuthStore, ids: &[u32]) -> Vec<u8> {
    let names: Vec<_> = ids.iter().map(u32::to_string).collect();
    let keys = store.get(KeyCategory::PreKey, &names).unwrap();
    let mut hash = sha1::Sha1::new();
    hash.update(creds.signed_identity_key.public);
    hash.update(creds.signed_pre_key.key_pair.public);
    hash.update(&creds.signed_pre_key.signature);
    for name in &names {
        let Some(KeyValue::PreKey(pair)) = keys.get(name) else {
            panic!("no pre-key {name}")
        };
        hash.update(pair.public);
    }
    hash.finalize().to_vec()
}

/// The answer to `request` for a server that holds `ids` with `hash`.
pub fn digest_reply(
    request: &BinaryNode,
    creds: &Credentials,
    ids: &[u32],
    hash: Vec<u8>,
) -> BinaryNode {
    let signed = &creds.signed_pre_key;
    let list = ids
        .iter()
        .map(|id| bytes("id", id.to_be_bytes()[1..].to_vec()))
        .collect();
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("digest").with_content(NodeContent::Children(vec![
                bytes(
                    "registration",
                    u32::from(creds.registration_id).to_be_bytes().to_vec(),
                ),
                bytes("type", vec![5]),
                bytes("identity", creds.signed_identity_key.public.to_vec()),
                BinaryNode::new("skey").with_content(NodeContent::Children(vec![
                    bytes("id", signed.key_id.to_be_bytes()[1..].to_vec()),
                    bytes("value", signed.key_pair.public.to_vec()),
                    bytes("signature", signed.signature.clone()),
                ])),
                BinaryNode::new("list").with_content(NodeContent::Children(list)),
                bytes("hash", hash),
            ])),
        ]))
}

/// The server's answer when it has no record of this device.
pub fn not_found(request: &BinaryNode) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "error")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("error")
                .attr("code", "404")
                .attr("text", "item-not-found"),
        ]))
}
