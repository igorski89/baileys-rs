use baileys_rs::{
    binary::{BinaryNode, NodeContent},
    crypto::{KeyPair, SignedKeyPair},
    signal::wire,
};
use serde_json::{Value, json};

fn hex(s: &Value) -> Vec<u8> {
    let s = s.as_str().unwrap();
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn key32(s: &Value) -> [u8; 32] {
    hex(s).try_into().unwrap()
}
fn as_json(node: &BinaryNode) -> Value {
    let content = match &node.content {
        None => Value::Null,
        Some(NodeContent::Bytes(bytes)) => {
            json!(bytes.iter().map(|b| format!("{b:02x}")).collect::<String>())
        }
        Some(NodeContent::Children(children)) => children.iter().map(as_json).collect(),
        Some(other) => panic!("unexpected content {other:?}"),
    };
    json!({"tag": node.tag, "attrs": node.attrs, "content": content})
}
fn signed(v: &Value) -> SignedKeyPair {
    SignedKeyPair {
        key_pair: KeyPair {
            public: key32(&v["public"]),
            private: [0; 32],
        },
        signature: hex(&v["signature"]),
        key_id: v["keyId"].as_u64().unwrap() as u32,
        timestamp_s: None,
    }
}

#[test]
fn pre_key_upload_digest_and_rotation_match_upstream() {
    let f: Value = serde_json::from_str(include_str!("fixtures/prekey_nodes.json")).unwrap();
    let input = &f["input"];
    let pre_keys = input["preKeys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| (k["id"].as_u64().unwrap() as u32, key32(&k["public"])));
    let upload = wire::pre_key_upload(
        input["registrationId"].as_u64().unwrap() as u32,
        &hex(&input["identity"]),
        pre_keys,
        &signed(&input["signed"]),
    );
    assert_eq!(as_json(&upload), f["upload"]);
    assert_eq!(as_json(&wire::encrypt_get("digest")), f["digest"]);
    assert_eq!(
        as_json(&wire::rotate_signed_pre_key(&signed(&input["rotate"]))),
        f["rotate"]
    );
}
