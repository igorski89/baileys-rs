use baileys_rs::{messages::generation, proto};
use prost::Message as _;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/message_generation.json")).unwrap()
}
fn hex(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
fn message(value: &Value) -> proto::Message {
    proto::Message::decode(hex(value.as_str().unwrap()).as_slice()).unwrap()
}
fn envelope(value: &Value) -> proto::WebMessageInfo {
    proto::WebMessageInfo::decode(hex(value.as_str().unwrap()).as_slice()).unwrap()
}
#[test]
fn content_selection_and_disappearing_settings_match_upstream() {
    let fixture = fixture();
    for case in fixture["classifications"].as_array().unwrap() {
        let message = message(&case["input"]);
        // This fixture came from a checkout with da03989 but not 7e5cce6,
        // which unwrapped a poll option's image here; released upstream
        // (7.1.1 to 7.3.1) names the wrapper, as tests/hd_albums_polls.rs
        // checks against 7.3.1.
        if message.poll_creation_option_image_message.is_some() {
            assert_eq!(
                generation::content_type(Some(&message)),
                Some("pollCreationOptionImageMessage")
            );
            continue;
        }
        assert_eq!(
            generation::content_type(Some(&message)),
            case["type"].as_str(),
            "{case}"
        );
    }
    assert_eq!(generation::content_type(None), None);
    for case in fixture["disappearing"].as_array().unwrap() {
        let actual =
            generation::disappearing_setting(case["expiration"].as_u64().map(|v| v as u32));
        assert_eq!(
            actual.encode_to_vec(),
            hex(case["output"].as_str().unwrap())
        );
    }
}
#[test]
fn forwarding_matches_upstream_without_mutating_original() {
    for case in fixture()["forwards"].as_array().unwrap() {
        let original = envelope(&case["input"]);
        let before = original.encode_to_vec();
        let result = generation::forward(&original, case["force"].as_bool().unwrap());
        let fields = original
            .message
            .as_ref()
            .map_or(0, |m| top_level_fields(&m.encode_to_vec()).len());
        if case.get("error").is_some() {
            assert!(result.is_err(), "{case}");
        } else if fields > 1 {
            // 7.3.1 forwarded every field of the message, the first taken as
            // the content (a sender-key distribution, too); master #3311
            // forwards the content field alone (see
            // `a_forward_carries_only_the_content`).
            let forwarded = result.unwrap().encode_to_vec();
            assert_eq!(top_level_fields(&forwarded).len(), 1, "{case}");
            for envelope in [2, 15, 35] {
                assert!(!top_level_fields(&forwarded).contains(&envelope), "{case}");
            }
        } else {
            assert_eq!(
                result
                    .unwrap_or_else(|e| panic!("{e:?} {case}"))
                    .encode_to_vec(),
                hex(case["output"].as_str().unwrap()),
                "{case}"
            );
        }
        assert_eq!(original.encode_to_vec(), before);
    }
}
#[test]
fn outgoing_envelopes_quote_context_and_expiration_match_upstream() {
    let fixture = fixture();
    for case in fixture["generated"].as_array().unwrap() {
        let mode = case["mode"].as_str().unwrap();
        let options = generation::Options {
            user_jid: "100:7@s.whatsapp.net".into(),
            message_id: Some("GENERATED".into()),
            timestamp_seconds: Some(1_700_000_000),
            quoted: matches!(mode, "quote" | "both")
                .then(|| envelope(case.get("quote").unwrap_or(&fixture["quote"]))),
            quoted_remote_jid_alt: case["quoteAlt"].as_str().map(Into::into),
            ephemeral_expiration: matches!(mode, "ephemeral" | "both").then_some(3600),
            channel_quotes: false,
            group_status: false,
            sound_sticker_quotes: false,
        };
        let actual = generation::from_content(
            case["jid"].as_str().unwrap(),
            message(&case["input"]),
            &options,
        );
        if case.get("error").is_some() {
            assert!(actual.is_err(), "{case}");
        } else {
            assert_eq!(
                actual
                    .unwrap_or_else(|e| panic!("{e:?} {case}"))
                    .encode_to_vec(),
                hex(case["output"].as_str().unwrap()),
                "{case}"
            );
        }
    }
}
#[test]
fn template_and_button_extraction_match_upstream() {
    for case in fixture()["extracted"].as_array().unwrap() {
        let input = (!case["input"].is_null()).then(|| message(&case["input"]));
        let actual = generation::extract(input.as_ref());
        if case["output"].is_null() {
            assert!(actual.is_none(), "{case}");
        } else {
            assert_eq!(
                actual.unwrap().encode_to_vec(),
                hex(case["output"].as_str().unwrap()),
                "{case}"
            );
        }
    }
}
#[test]
fn defaults_generate_unique_ids_and_reject_invalid_quote_content() {
    let options = generation::Options::default();
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let first = generation::from_content("200@s.whatsapp.net", proto::Message::default(), &options)
        .unwrap();
    let second =
        generation::from_content("200@s.whatsapp.net", proto::Message::default(), &options)
            .unwrap();
    assert_ne!(
        first.key.as_ref().unwrap().id,
        second.key.as_ref().unwrap().id
    );
    assert!(
        first
            .key
            .as_ref()
            .unwrap()
            .id
            .as_ref()
            .unwrap()
            .starts_with("3EB0")
    );
    assert!(first.message_timestamp.unwrap() >= before);
    let bad_quote = generation::Options {
        quoted: Some(proto::WebMessageInfo::default()),
        ..options
    };
    let result = generation::from_content(
        "200@s.whatsapp.net",
        proto::Message {
            extended_text_message: Some(Box::default()),
            ..Default::default()
        },
        &bad_quote,
    );
    assert_eq!(result.unwrap_err().status_code(), Some(400));
}

/// Upstream master #3311 (ecd76b92): a forward carries only the content, not
/// the sender-key distribution or `messageContextInfo` of the stored message
/// (a group message keeps its sender's key in the same `Message`).
#[test]
fn a_forward_carries_only_the_content() {
    let original = proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some("123@g.us".into()),
            from_me: Some(false),
            id: Some("FWD".into()),
            participant: Some("200@s.whatsapp.net".into()),
        }),
        message: Some(proto::Message {
            sender_key_distribution_message: Some(proto::message::SenderKeyDistributionMessage {
                group_id: Some("123@g.us".into()),
                axolotl_sender_key_distribution_message: Some(vec![1, 2, 3]),
            }),
            image_message: Some(Box::new(proto::message::ImageMessage {
                caption: Some("look".into()),
                ..Default::default()
            })),
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(vec![9; 32]),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let forwarded = generation::forward(&original, false).unwrap();
    assert!(forwarded.sender_key_distribution_message.is_none());
    assert!(forwarded.message_context_info.is_none());
    let image = forwarded.image_message.unwrap();
    assert_eq!(image.caption.as_deref(), Some("look"));
    let context = image.context_info.unwrap();
    assert_eq!(context.is_forwarded, Some(true));
    assert_eq!(context.forwarding_score, Some(1));
    // A poll carries its secret in `messageContextInfo`, after the content
    // in field order: only the poll is forwarded.
    let mut poll = original.clone();
    let message = poll.message.as_mut().unwrap();
    message.image_message = None;
    message.sender_key_distribution_message = None;
    message.poll_creation_message_v3 = Some(Box::new(proto::message::PollCreationMessage {
        name: Some("lunch?".into()),
        ..Default::default()
    }));
    let forwarded = generation::forward(&poll, false).unwrap();
    assert!(forwarded.message_context_info.is_none());
    assert!(forwarded.poll_creation_message_v3.is_some());
    // Plain text with a key distribution goes as extended text, alone.
    let mut text = original.clone();
    let message = text.message.as_mut().unwrap();
    message.image_message = None;
    message.conversation = Some("hello".into());
    let forwarded = generation::forward(&text, false).unwrap();
    assert!(forwarded.sender_key_distribution_message.is_none());
    assert!(forwarded.conversation.is_none());
    assert_eq!(
        forwarded.extended_text_message.unwrap().text.as_deref(),
        Some("hello")
    );
}

/// The field numbers at the top level of an encoded message.
fn top_level_fields(mut bytes: &[u8]) -> Vec<u64> {
    let mut fields = vec![];
    while !bytes.is_empty() {
        let key = prost::encoding::decode_varint(&mut bytes).unwrap();
        let wire = prost::encoding::WireType::try_from(key & 7).unwrap();
        prost::encoding::skip_field(wire, (key >> 3) as u32, &mut bytes, Default::default())
            .unwrap();
        fields.push(key >> 3);
    }
    fields.dedup();
    fields
}
