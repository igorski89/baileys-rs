//! Scheduled messages (upstream 7.2.4, #3163): stanza meta, reveal keys and decryption,
//! against `tests/fixtures/scheduled_messages.json` (scripts/generate-scheduled-message-fixtures.mjs).
use baileys_rs::{
    binary::{BinaryNode, NodeContent},
    proto, scheduled,
};
use prost::Message as _;
use serde_json::{Value, json};

fn hex(value: &Value) -> Vec<u8> {
    let text = value["hex"].as_str().unwrap();
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}
fn node(value: &Value) -> BinaryNode {
    let mut node = BinaryNode::new(value["tag"].as_str().unwrap());
    for (k, v) in value["attrs"].as_object().unwrap() {
        node = node.attr(k, v.as_str().unwrap());
    }
    match value.get("content") {
        Some(Value::Array(children)) => node.with_content(NodeContent::Children(
            children.iter().map(self::node).collect(),
        )),
        Some(bytes) => node.with_content(NodeContent::Bytes(hex(bytes))),
        None => node,
    }
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/scheduled_messages.json")).unwrap()
}

#[test]
fn stanza_meta_is_read_as_upstream() {
    for case in fixture()["meta"].as_array().unwrap() {
        let meta = scheduled::parse_meta(&node(&case["stanza"]));
        let actual = meta.map(|m| {
            let mut value = json!({
                "scheduledTimestamp": m.scheduled_timestamp,
                "revealKeyId": m.reveal_key_id,
            });
            if let Some(key) = m.reveal_key {
                value["revealKey"] =
                    json!({"hex": key.iter().map(|b| format!("{b:02x}")).collect::<String>()});
            }
            value
        });
        assert_eq!(actual.unwrap_or(Value::Null), case["result"], "{case}");
    }
}

#[test]
fn reveal_keys_are_decoded_as_upstream() {
    for case in fixture()["rk"].as_array().unwrap() {
        // Upstream also refuses non-strings; a reveal key here is always text.
        let Some(rk) = case["value"].as_str() else {
            assert!(case["result"].is_null());
            continue;
        };
        let actual = scheduled::decode_reveal_key(rk)
            .map(|k| json!({"hex": k.iter().map(|b| format!("{b:02x}")).collect::<String>()}));
        assert_eq!(actual.unwrap_or(Value::Null), case["result"], "{case}");
    }
}

#[test]
fn conditional_reveal_messages_are_decrypted_as_upstream() {
    for case in fixture()["decrypt"].as_array().unwrap() {
        let message = &case["message"];
        let iv = (!message["encIv"].is_null()).then(|| hex(&message["encIv"]));
        let payload = (!message["encPayload"].is_null()).then(|| hex(&message["encPayload"]));
        let outer =
            (!case["outerMessageSecret"].is_null()).then(|| hex(&case["outerMessageSecret"]));
        let result = scheduled::decrypt(
            iv.as_deref(),
            payload.as_deref(),
            &hex(&case["revealKey"]),
            outer.as_deref(),
        );
        match case.get("output").and_then(Value::as_str) {
            Some(output) => {
                let expected =
                    proto::Message::decode(hex(&json!({ "hex": output })).as_slice()).unwrap();
                assert_eq!(result.unwrap(), expected, "{case}");
            }
            None => assert!(result.is_err(), "{case}"),
        }
    }
}

#[test]
fn cache_keys_and_retention_match_upstream() {
    let keys = &fixture()["keys"];
    assert_eq!(scheduled::pending_key("R"), keys["pending"]);
    assert_eq!(scheduled::orphan_key("R"), keys["orphan"]);
    assert_eq!(scheduled::cancelled_key("R"), keys["cancelled"]);
    assert_eq!(scheduled::RETENTION.as_secs(), keys["retention"]);
}
