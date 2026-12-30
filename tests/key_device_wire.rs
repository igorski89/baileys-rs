//! Upstream master #3615 adds `device` to message keys in events. A caller
//! that passes such a key back (a reaction, an edit, a delete, a quote) must
//! send exactly what it sent before: `device` is not part of the protobuf
//! key, so it never reaches the wire. (Read receipts take `proto::MessageKey`
//! values, which have no `device` field.) The parsed content is compared,
//! not bytes: the protobuf key has no `device` field, so equal parsed content
//! is equal output.
use baileys_rs::{messages::generation::content_from_json, socket::SendOptions};
use serde_json::{Value, json};

fn received_key(device: bool) -> Value {
    let mut key = json!({
        "remoteJid": "120363000000000000@g.us",
        "fromMe": false,
        "id": "3EB0ABCDEF",
        "participant": "111111111111111@lid",
        "participantAlt": "5511888888888@s.whatsapp.net",
        "addressingMode": "lid",
    });
    if device {
        key["device"] = json!(7);
    }
    key
}

#[test]
fn a_received_key_with_its_device_sends_what_it_sent_without() {
    let contents = |key: Value| {
        vec![
            json!({"react": {"text": "👍", "key": key}}),
            json!({"text": "fixed", "edit": key}),
            json!({"delete": key}),
            json!({"pin": key, "type": 1, "time": 86400}),
            json!({"pollVote": {"key": key, "selectedOptions": ["A"]}}),
            json!({"eventResponse": {"key": key, "response": "going"}}),
            json!({"addPollOption": {"key": key, "optionName": "C"}}),
        ]
    };
    for (with, without) in contents(received_key(true))
        .into_iter()
        .zip(contents(received_key(false)))
    {
        let a = content_from_json(&with).unwrap();
        let b = content_from_json(&without).unwrap();
        assert_eq!(format!("{a:?}"), format!("{b:?}"), "{with}");
        assert!(!format!("{a:?}").contains("device"), "{with}");
    }
    let quoted = |key: Value| json!({"quoted": {"key": key, "message": {"conversation": "hi"}, "messageTimestamp": 1700000000}});
    let a = SendOptions::from_json(&quoted(received_key(true))).unwrap();
    let b = SendOptions::from_json(&quoted(received_key(false))).unwrap();
    assert_eq!(format!("{:?}", a.quoted), format!("{:?}", b.quoted));
    assert!(a.quoted.is_some());
}
