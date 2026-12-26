use baileys_rs::proto::{self, Message, MessageKey, WebMessageInfo};
use prost::Message as _;

#[test]
fn encodes_conversation_and_key_with_upstream_field_numbers() {
    let message = Message {
        conversation: Some("hello".into()),
        ..Default::default()
    };
    assert_eq!(message.encode_to_vec(), b"\x0a\x05hello");
    let key = MessageKey {
        remote_jid: Some("123@lid".into()),
        from_me: Some(true),
        id: Some("ABC".into()),
        ..Default::default()
    };
    assert_eq!(key.encode_to_vec(), b"\x0a\x07123@lid\x10\x01\x1a\x03ABC");
    let info = WebMessageInfo {
        key: Some(key),
        message: Some(message),
        message_timestamp: Some(u64::MAX),
        ..Default::default()
    };
    assert_eq!(
        WebMessageInfo::decode(info.encode_to_vec().as_slice()).unwrap(),
        info
    );
}

#[test]
fn polls_with_an_end_time_decode_as_version_six() {
    // The payload of WhiskeySockets/Baileys#2915: only field 119, named "x".
    let message = Message::decode(&[0xba, 0x07, 0x03, 0x12, 0x01, 0x78][..]).unwrap();
    let poll = message.poll_creation_message_v6.as_ref().unwrap();
    assert_eq!(poll.name.as_deref(), Some("x"));
    assert_eq!(
        baileys_rs::messages::generation::content_type(Some(&message)),
        Some("pollCreationMessageV6")
    );
}
/// Upstream master 67f6e8ae (#3441): WhatsApp Web drops a whole message when
/// a repeated number arrives packed and its schema doesn't mark the field
/// packed, as with the scan lengths of a progressive JPEG. These fields are
/// written one by one; the packed form still decodes.
#[test]
fn repeated_numbers_that_web_reads_unpacked_are_written_unpacked() {
    let image = proto::message::ImageMessage {
        scan_lengths: vec![1, 300],
        ..Default::default()
    };
    // Field 22, varint, once per value.
    assert_eq!(
        image.encode_to_vec(),
        [0xb0, 0x01, 0x01, 0xb0, 0x01, 0xac, 0x02]
    );
    let packed = [0xb2, 0x01, 0x03, 0x01, 0xac, 0x02];
    assert_eq!(
        proto::message::ImageMessage::decode(&packed[..])
            .unwrap()
            .scan_lengths,
        [1, 300]
    );
    let payload = proto::ClientPayload {
        shards: vec![1, 2],
        ..Default::default()
    };
    assert_eq!(payload.encode_to_vec(), [0x70, 0x01, 0x70, 0x02]);
    // The other six, each with the values 1 and 2.
    let tag = |field: u8| field << 3;
    let one_by_one = |field: u8| vec![tag(field), 1, tag(field), 2];
    assert_eq!(
        proto::BotCapabilityMetadata {
            capabilities: vec![1, 2],
        }
        .encode_to_vec(),
        one_by_one(1)
    );
    let modes = proto::BotModeSelectionMetadata {
        mode: vec![1, 2],
        override_mode: vec![1, 2],
    };
    assert_eq!(
        modes.encode_to_vec(),
        [one_by_one(1), one_by_one(2)].concat()
    );
    assert_eq!(
        proto::device_capabilities::ReverseHistorySync {
            enabled_products: vec![1, 2],
        }
        .encode_to_vec(),
        one_by_one(1)
    );
    assert_eq!(
        proto::sync_action_value::LabelReorderingAction {
            sorted_label_ids: vec![1, 2],
        }
        .encode_to_vec(),
        one_by_one(1)
    );
    let privacy = proto::sync_action_value::StatusPrivacyAction {
        modes: vec![1, 2],
        ..Default::default()
    };
    assert_eq!(privacy.encode_to_vec(), one_by_one(6));
}
