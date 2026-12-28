//! The helpers of HD photos, albums and image polls (roadmap track 9), with
//! upstream 7.3.1's values from `tests/fixtures/hd_albums_polls.json`
//! (`scripts/generate-hd-album-poll-fixtures.mjs`): the image poll
//! `optionHash`, and how the content type and normalized content of the
//! association wrappers read (7.1.1 row 13).
use baileys_rs::{
    messages::generation::{self, content_from_json, poll_option_hash},
    proto, relay,
};
use prost::Message as _;
use serde_json::{Value, json};

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn to_hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/hd_albums_polls.json")).unwrap()
}

#[test]
fn option_hashes_match_upstream() {
    let f = fixture();
    let cases = f["optionHashes"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    for case in cases {
        assert_eq!(
            poll_option_hash(
                case["name"].as_str().unwrap(),
                &hex(case["digest"].as_str().unwrap())
            ),
            case["optionHash"].as_str().unwrap(),
            "{case}"
        );
    }
}

/// `getContentType` names the wrapper (7.3.1, 7e5cce6) and
/// `normalizeMessageContent` reaches what it wraps (7.1.1 row 13), on
/// received messages as on sent ones.
#[test]
fn association_wrappers_read_as_upstream() {
    let f = fixture();
    for case in f["wrappers"].as_array().unwrap() {
        let message =
            proto::Message::decode(hex(case["message"].as_str().unwrap()).as_slice()).unwrap();
        assert_eq!(
            generation::content_type(Some(&message)),
            case["contentType"].as_str(),
            "{case}"
        );
        let normalized = relay::normalize(Some(&message));
        assert_eq!(
            normalized.map(|m| to_hex(&m.encode_to_vec())),
            case["normalized"].as_str().map(str::to_owned),
            "{case}"
        );
        assert_eq!(
            generation::content_type(normalized),
            case["normalizedType"].as_str(),
            "{case}"
        );
        // A poll option's image downloads as the image (or video) it is.
        let download = baileys_rs::media::download_content(Some(&message));
        let media =
            normalized.is_some_and(|m| m.image_message.is_some() || m.video_message.is_some());
        assert_eq!(
            matches!(download, Err(baileys_rs::media::Error::MissingMediaKey)),
            media,
            "{case}: {download:?}"
        );
    }
}

/// `association` is read from any content, with the parent as a key or a
/// whole message; `contentType` and `optionImageHashes` from a poll.
#[test]
fn association_and_image_poll_options_are_read_from_json() {
    let key = json!({"remoteJid": "1@g.us", "fromMe": true, "id": "P", "remoteJidAlt": "x@lid"});
    for parent in [
        key.clone(),
        json!({"key": key, "message": {"conversation": "p"}}),
    ] {
        let (_, modifiers) = content_from_json(
            &json!({"text": "t", "association": {"type": "BOT_PLUGIN", "parent": parent}}),
        )
        .unwrap();
        let association = modifiers.association.unwrap();
        assert_eq!(association.kind, "BOT_PLUGIN");
        assert_eq!(association.parent.id.as_deref(), Some("P"));
        assert_eq!(association.parent.remote_jid.as_deref(), Some("1@g.us"));
        assert_eq!(association.parent.from_me, Some(true));
    }
    for absent in [json!(null), json!(false), json!(0)] {
        let (_, modifiers) =
            content_from_json(&json!({"text": "t", "association": absent})).unwrap();
        assert!(modifiers.association.is_none());
    }
    for bad in [
        json!({"type": "HD"}),
        json!({"type": 5, "parent": key}),
        json!("HD"),
    ] {
        assert!(content_from_json(&json!({"text": "t", "association": bad})).is_err());
    }
    let digest = json!({"type": "Buffer", "data": "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="});
    let (content, _) = content_from_json(&json!({"poll": {"name": "p", "values": ["a"],
        "contentType": "IMAGE", "optionImageHashes": [digest, "not bytes"]}}))
    .unwrap();
    let generation::Content::Poll(poll) = content else {
        panic!()
    };
    assert_eq!(
        poll.content_type,
        Some(proto::message::PollContentType::Image)
    );
    assert_eq!(poll.option_image_hashes, Some(vec![vec![1; 32], vec![]]));
    let (content, _) = content_from_json(&json!({"poll": {"name": "p", "values": ["a"],
        "contentType": "SOMETHING", "optionImageHashes": "x"}}))
    .unwrap();
    let generation::Content::Poll(poll) = content else {
        panic!()
    };
    assert_eq!(poll.content_type, None);
    assert_eq!(poll.option_image_hashes, Some(vec![]));
}
