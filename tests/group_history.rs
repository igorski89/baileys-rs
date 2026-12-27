//! Group history bundles against upstream 7.3.1's group-history.ts
//! (scripts/generate-group-history-fixtures.mjs).
use baileys_rs::{group_history as gh, proto};
use prost::Message as _;
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/group_history.json")).unwrap()
}
fn unhex(v: &Value) -> Vec<u8> {
    let s = v.as_str().unwrap();
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
/// A record as upstream holds it: the message without Message field 121, and
/// that field as upstream's separate `pollAddOption`.
fn record(message: &proto::WebMessageInfo) -> Value {
    let mut copy = message.clone();
    let add = copy
        .message
        .as_mut()
        .and_then(|m| m.poll_add_option_message.take());
    let mut value = json!({"wire": hex(&copy.encode_to_vec())});
    if let Some(add) = add {
        value["pollAddOption"] = json!(hex(&add.encode_to_vec()));
    }
    value
}
fn history_json(history: &gh::GroupHistory) -> Value {
    json!({
        "messages": history.messages.iter().map(record).collect::<Vec<_>>(),
        "lists": history.lists.iter().map(|l| json!({
            "messages": l.messages.iter().map(record).collect::<Vec<_>>(),
            "parent": l.parent.as_ref().map(|k| hex(&k.encode_to_vec())),
            "associationType": l.association_type,
        })).collect::<Vec<_>>(),
        "comments": history.comments.iter().map(record).collect::<Vec<_>>(),
        "pins": history.pins.iter().map(record).collect::<Vec<_>>(),
        "theme": history.theme.as_ref().map(record),
    })
}
fn error_json(error: &gh::Error) -> Value {
    json!({"status": error.status(), "message": error.to_string()})
}
/// Errors without an upstream status are zlib's or protobufjs' own; only
/// their presence is compared.
fn assert_error(error: &gh::Error, expected: &Value, label: &str) {
    if expected["status"].is_null() {
        assert_eq!(error.status(), None, "{label}: {error}");
    } else {
        assert_eq!(error_json(error), *expected, "{label}");
    }
}

#[test]
fn decoding_matches_upstream() {
    for case in fixture()["decode"].as_array().unwrap() {
        let label = case["label"].as_str().unwrap();
        let max = case["max"]
            .as_u64()
            .map_or(gh::MAX_INFLATED_BYTES, |m| m as usize);
        let result = gh::decompress(&unhex(&case["bytes"]), max).and_then(|b| gh::decode(&b));
        match (result, case.get("error")) {
            (Err(error), Some(expected)) => assert_error(&error, expected, label),
            (Ok(history), None) => {
                if let Some(summary) = case.get("summary") {
                    let observed = json!({
                        "messages": history.messages.len(),
                        "lists": history.lists.iter().map(|l| l.messages.len()).collect::<Vec<_>>(),
                    });
                    assert_eq!(observed, *summary, "{label}");
                } else {
                    assert_eq!(history_json(&history), case["history"], "{label}");
                }
            }
            (result, expected) => panic!("{label}: {result:?} but expected {expected:?}"),
        }
    }
}

#[test]
fn receivers_match_upstream_with_ghsa_jh5r() {
    for case in fixture()["receivers"].as_array().unwrap() {
        let metadata = case["metadata"].as_str().map(|_| {
            proto::message::MessageHistoryMetadata::decode(unhex(&case["metadata"]).as_slice())
                .unwrap()
        });
        let me: Vec<Option<&str>> = case["me"]
            .as_array()
            .unwrap()
            .iter()
            .map(Value::as_str)
            .collect();
        assert_eq!(
            gh::is_receiver(metadata.as_ref(), &me),
            case["expected"].as_bool().unwrap(),
            "{}",
            case["label"]
        );
    }
}

#[test]
fn validation_matches_upstream() {
    for case in fixture()["validation"].as_array().unwrap() {
        let label = case["label"].as_str().unwrap();
        let bundle =
            proto::message::MessageHistoryBundle::decode(unhex(&case["bundle"]).as_slice())
                .unwrap();
        match (gh::validate_bundle(&bundle), case.get("error")) {
            (Ok(()), None) => {}
            (Err(error), Some(expected)) => assert_eq!(error_json(&error), *expected, "{label}"),
            (result, expected) => panic!("{label}: {result:?} but expected {expected:?}"),
        }
    }
}

#[test]
fn processing_matches_upstream() {
    for case in fixture()["process"].as_array().unwrap() {
        let label = case["label"].as_str().unwrap();
        let key = proto::MessageKey::decode(unhex(&case["bundle"]["key"]).as_slice()).unwrap();
        let history = gh::decode(&unhex(&case["history"])).unwrap();
        let result = gh::process(
            &key,
            case["bundle"]["participant"].as_str(),
            history,
            case["me"].as_str().unwrap(),
            case["meLid"].as_str(),
            case["now"].as_u64().unwrap(),
        );
        match (result, case.get("error")) {
            (Ok(messages), None) => assert_eq!(
                json!(messages.iter().map(record).collect::<Vec<_>>()),
                case["messages"],
                "{label}"
            ),
            (Err(error), Some(expected)) => assert_eq!(error_json(&error), *expected, "{label}"),
            (result, expected) => panic!("{label}: {result:?} but expected {expected:?}"),
        }
    }
}
