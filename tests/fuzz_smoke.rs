//! Deterministic mutation smoke test for code that reads server input or
//! stored state: mutated inputs may fail, but must never panic. This is not a
//! fuzzer (no coverage feedback); it runs on stable Rust in the normal test run.
use baileys_rs::{
    binary,
    messages::{self, own::UpsertKind},
    proto,
    signal::direct::Record,
    socket::Event,
};
use prost::Message as _;
use serde_json::Value;

/// xorshift64*, so every run tries the same inputs.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

fn mutate(rng: &mut Rng, input: &[u8]) -> Vec<u8> {
    let mut out = input.to_vec();
    for _ in 0..=rng.below(4) {
        match rng.below(6) {
            0 if !out.is_empty() => {
                let i = rng.below(out.len());
                out[i] ^= 1 << rng.below(8);
            }
            1 if !out.is_empty() => {
                let i = rng.below(out.len());
                out[i] = rng.next() as u8;
            }
            2 if !out.is_empty() => out.truncate(rng.below(out.len())),
            3 => {
                let i = rng.below(out.len() + 1);
                out.insert(i, rng.next() as u8);
            }
            4 if !out.is_empty() => {
                let i = rng.below(out.len());
                out.remove(i);
            }
            _ => {
                let i = rng.below(out.len() + 1);
                out.splice(i..i, [0xff, 0xfe, 0xfd, 0x00]);
            }
        }
    }
    out
}

fn fixture(name: &str) -> Value {
    let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Binary stanzas from the server, and the envelope decoding that follows.
#[test]
fn mutated_stanzas_never_panic() {
    let mut rng = Rng(0x5eed_0001);
    let wires: Vec<Vec<u8>> = fixture("binary.json")
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|case| {
            Some(
                case["wire"]
                    .as_array()?
                    .iter()
                    .map(|b| b.as_u64().unwrap() as u8)
                    .collect(),
            )
        })
        .collect();
    assert!(wires.len() > 10, "binary fixtures missing");
    let mut decoded = 0;
    for wire in &wires {
        for _ in 0..2000 {
            let input = mutate(&mut rng, wire);
            if let Ok(node) = binary::decode(&input) {
                decoded += 1;
                let _ = messages::decode_node(&node, "100:7@s.whatsapp.net", "900:7@lid");
            }
        }
    }
    assert!(
        decoded > 0,
        "no mutated stanza decoded; the test exercises nothing"
    );
}

/// Message protobufs from other clients, through the upstream-shaped JSON that
/// callers receive.
#[test]
fn mutated_messages_convert_to_upstream_json_without_panicking() {
    let mut rng = Rng(0x5eed_0002);
    let seeds: Vec<Vec<u8>> = vec![
        proto::Message {
            conversation: Some("hello".into()),
            ..Default::default()
        }
        .encode_to_vec(),
        proto::Message {
            image_message: Some(Box::new(proto::message::ImageMessage {
                url: Some("https://mmg.whatsapp.net/x".into()),
                mimetype: Some("image/jpeg".into()),
                file_length: Some(1234),
                media_key: Some(vec![1; 32]),
                ..Default::default()
            })),
            ..Default::default()
        }
        .encode_to_vec(),
        proto::Message {
            poll_creation_message_v3: Some(Box::new(proto::message::PollCreationMessage {
                name: Some("poll".into()),
                selectable_options_count: Some(1),
                ..Default::default()
            })),
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(vec![7; 32]),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec(),
    ];
    let mut converted = 0;
    for seed in &seeds {
        for _ in 0..3000 {
            let Ok(message) = proto::Message::decode(mutate(&mut rng, seed).as_slice()) else {
                continue;
            };
            let unwrapped = messages::unwrap_device_sent_message(message);
            let event = Event::MessagesUpserted(messages::own::Upsert {
                messages: vec![proto::WebMessageInfo {
                    key: Some(proto::MessageKey {
                        remote_jid: Some("1@s.whatsapp.net".into()),
                        from_me: Some(false),
                        id: Some("ID".into()),
                        participant: None,
                    }),
                    message_timestamp: Some(rng.next() >> 1),
                    message: Some(unwrapped),
                    ..Default::default()
                }],
                kind: UpsertKind::Notify,
                request_id: None,
                metadata: vec![],
                metadata_indices: vec![],
                runtime_fields: vec![],
            });
            let _ = event.upstream();
            converted += 1;
        }
    }
    assert!(converted > 0);
}

/// Stored session rows: corrupted JSON values must be rejected, not panic.
#[test]
fn mutated_session_rows_never_panic() {
    let mut rng = Rng(0x5eed_0003);
    let rows: Vec<Value> = ["alice", "bob"]
        .iter()
        .map(|p| fixture("direct.json")["initial"][p].clone())
        .filter(|v| !v.is_null())
        .collect();
    assert!(!rows.is_empty());
    let replacements = [
        Value::Null,
        Value::from(-1),
        Value::from(u64::MAX),
        Value::from(1.5),
        Value::from(""),
        Value::from("AAAA"),
        Value::from("not base64!"),
        Value::Array(vec![]),
        Value::Object(Default::default()),
    ];
    fn leaves(value: &Value, path: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
        match value {
            Value::Object(map) => {
                for (k, v) in map {
                    path.push(k.clone());
                    out.push(path.clone());
                    leaves(v, path, out);
                    path.pop();
                }
            }
            _ => {}
        }
    }
    for row in &rows {
        let mut paths = Vec::new();
        leaves(row, &mut Vec::new(), &mut paths);
        for _ in 0..3000 {
            let mut mutated = row.clone();
            let path = &paths[rng.below(paths.len())];
            let mut target = &mut mutated;
            for key in path {
                target = &mut target[key.as_str()];
            }
            *target = replacements[rng.below(replacements.len())].clone();
            if let Ok(record) = Record::from_json(mutated) {
                let _ = record.to_json();
            }
        }
    }
}
