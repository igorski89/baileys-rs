use baileys_rs::proto::{Message, MessageKey, WebMessageInfo};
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
