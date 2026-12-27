//! Channels (roadmap track 6) against upstream 7.3.1: tests/fixtures/channels.json,
//! from scripts/generate-channel-fixtures.mjs.
use baileys_rs::{
    binary::{self, BinaryNode},
    messages::{self, Decryptor},
    proto, signal,
};
use prost::Message;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/channels.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn node(s: &str) -> BinaryNode {
    binary::decode(&hex(s)).unwrap()
}

/// Channel posts arrive as plaintext: no session is ever used.
struct Plain;
impl Decryptor for Plain {
    fn decrypt_direct(
        &self,
        _: &str,
        _: signal::direct::MessageType,
        _: &[u8],
    ) -> Result<Vec<u8>, messages::Error> {
        Err(messages::Error::Signal(signal::Error::NoSession))
    }
    fn decrypt_group(&self, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>, messages::Error> {
        Err(messages::Error::Signal(signal::Error::NoSession))
    }
    fn process_distribution(
        &self,
        _: &str,
        _: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), messages::Error> {
        Ok(())
    }
}

/// Received channel posts, edits, deletes and reactions decode as upstream
/// 7.3.1's `decryptMessageNode` decodes them: the key (with `server_id`),
/// the content, and the "absent" stub for a stanza without plaintext (a
/// delete sent as WhatsApp Web sends one, or a bare `<reaction>`).
#[test]
fn received_channel_stanzas_decode_as_upstream() {
    let f = fixture();
    let cases = f["receive"].as_array().unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
        let stanza = node(case["stanza"].as_str().unwrap());
        let decrypted = messages::decrypt_node(
            &stanza,
            "5550001:2@s.whatsapp.net",
            "5550000:2@lid",
            &Plain,
        )
        .unwrap();
        let envelope = decrypted.envelope;
        let id = case["key"]["id"].as_str().unwrap();
        let key = envelope.message.key.as_ref().unwrap();
        assert_eq!(
            key.remote_jid.as_deref(),
            case["key"]["remoteJid"].as_str(),
            "{id}"
        );
        assert_eq!(key.from_me, case["key"]["fromMe"].as_bool(), "{id}");
        assert_eq!(key.id.as_deref(), Some(id));
        assert_eq!(
            key.participant.as_deref(),
            case["key"]["participant"].as_str(),
            "{id}"
        );
        assert_eq!(
            envelope.key_metadata.server_id.as_deref(),
            case["key"]["server_id"].as_str(),
            "{id}"
        );
        assert_eq!(envelope.author, case["author"].as_str().unwrap(), "{id}");
        assert_eq!(
            envelope.message.message_stub_type,
            case["stubType"].as_i64().map(|v| v as i32),
            "{id}"
        );
        let parameters: Vec<String> = case["stubParameters"]
            .as_array()
            .map(|a| a.iter().map(|v| v.as_str().unwrap().to_owned()).collect())
            .unwrap_or_default();
        assert_eq!(envelope.message.message_stub_parameters, parameters, "{id}");
        assert_eq!(
            envelope.message.message.as_ref().map(|m| m.encode_to_vec()),
            case["message"].as_str().map(hex),
            "{id}"
        );
        assert_eq!(
            envelope.message.message_timestamp,
            Some(case["timestamp"].as_u64().unwrap()),
            "{id}"
        );
    }
}
