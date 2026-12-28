//! Hosted (business-API) devices — device 99, `@hosted` and `@hosted.lid` —
//! against upstream 7.3.1's own code (`scripts/generate-hosted-fixtures.mjs`,
//! `tests/fixtures/hosted.json`): device listing, Signal addresses, LID
//! mappings, the envelope of hosted stanzas (key, cleaned key, the session
//! each part is decrypted on, the mapping and migration it triggers), and
//! sessions with hosted devices through mappings and migrations.
use baileys_rs::{
    auth::{Credentials, KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{self, BinaryNode, NodeContent},
    crypto::{KeyPair, SignedKeyPair},
    messages::{self, Decryptor, SignalDecryptor},
    proto,
    signal::{
        Address, Error,
        direct::{MessageType, Repository},
        mapping::Mapping,
    },
    usync::{self, Protocol, Query},
};
use prost::Message as _;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/hosted.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn device_lists_address_device_99_and_hosted_lids_as_upstream() {
    let f = fixture();
    let query = Query::default()
        .with_protocol(Protocol::Devices)
        .with_protocol(Protocol::Lid);
    for (index, case) in f["devices"].as_array().unwrap().iter().enumerate() {
        let reply = binary::decode(&hex(case["reply"].as_str().unwrap())).unwrap();
        let parsed = query.parse(&reply).unwrap().unwrap();
        for expected in case["extracted"].as_array().unwrap() {
            let extracted = usync::extract_device_jids(
                &parsed.list,
                expected["me"].as_str().unwrap(),
                expected["meLid"].as_str().unwrap(),
                expected["exclude"].as_bool().unwrap(),
            )
            .unwrap()
            .into_iter()
            .map(|j| {
                json!({"user": j.user, "device": j.device, "domainType": j.domain_type, "server": j.server})
            })
            .collect::<Vec<_>>();
            assert_eq!(
                Value::Array(extracted),
                expected["result"],
                "reply {index} for {} {} exclude {}",
                expected["me"],
                expected["meLid"],
                expected["exclude"]
            );
        }
    }
}

#[test]
fn signal_addresses_of_hosted_jids_match_upstream() {
    for case in fixture()["addresses"].as_array().unwrap() {
        let jid = case["jid"].as_str().unwrap();
        match Address::from_jid(jid) {
            Ok(address) => assert_eq!(address.to_string(), case["address"], "{jid}"),
            Err(_) => assert!(case.get("error").is_some(), "{jid}: {case}"),
        }
    }
}

fn mapping_rows(store: &SqliteAuthStore) -> Value {
    let ids = store
        .transaction(|tx| tx.key_ids(KeyCategory::LidMapping))
        .unwrap();
    let rows = store
        .get(KeyCategory::LidMapping, &ids)
        .unwrap()
        .into_iter()
        .map(|(id, value)| match value {
            KeyValue::LidMapping(user) => (id, json!(user)),
            _ => unreachable!(),
        })
        .collect::<serde_json::Map<_, _>>();
    Value::Object(rows)
}
fn mappings(list: Vec<Mapping>) -> Value {
    Value::Array(
        list.into_iter()
            .map(|m| json!({"lid": m.lid, "pn": m.pn}))
            .collect(),
    )
}
fn strings(v: &Value) -> Vec<String> {
    serde_json::from_value(v.clone()).unwrap()
}

#[test]
fn hosted_lid_mappings_match_upstream() {
    for case in fixture()["mapping"].as_array().unwrap() {
        let store = SqliteAuthStore::in_memory().unwrap();
        let repo = Repository::new(store.clone());
        let mapping = repo.lid_mapping();
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{} step {index}", case["name"]);
            match step["op"].as_str().unwrap() {
                "store" => {
                    let pairs = step["pairs"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| Mapping {
                            pn: p["pn"].as_str().unwrap().into(),
                            lid: p["lid"].as_str().unwrap().into(),
                        })
                        .collect::<Vec<_>>();
                    let result = mapping.store_mappings(&pairs);
                    assert_eq!(result.is_err(), !step["error"].is_null(), "{at}");
                    assert_eq!(mapping_rows(&store), step["rows"], "{at}");
                }
                "lookup" => {
                    for pair in step["lid"].as_array().unwrap() {
                        let pn = pair[0].as_str().unwrap();
                        assert_eq!(
                            json!(mapping.get_lid_for_pn(pn).unwrap()),
                            pair[1],
                            "{at} {pn}"
                        );
                    }
                    for pair in step["pn"].as_array().unwrap() {
                        let lid = pair[0].as_str().unwrap();
                        assert_eq!(
                            json!(mapping.get_pn_for_lid(lid).unwrap()),
                            pair[1],
                            "{at} {lid}"
                        );
                    }
                    let pns = step["lid"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| p[0].as_str().unwrap().to_owned())
                        .collect::<Vec<_>>();
                    let lids = step["pn"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| p[0].as_str().unwrap().to_owned())
                        .collect::<Vec<_>>();
                    assert_eq!(
                        mappings(mapping.get_lids_for_pns(&pns).unwrap()),
                        step["lids"],
                        "{at}"
                    );
                    assert_eq!(
                        mappings(mapping.get_pns_for_lids(&lids).unwrap()),
                        step["pns"],
                        "{at}"
                    );
                }
                op => panic!("unknown step {op}"),
            }
        }
    }
}

fn node(v: &Value) -> BinaryNode {
    let mut out = BinaryNode::new(v["tag"].as_str().unwrap());
    for (k, a) in v["attrs"].as_object().unwrap() {
        out.attrs.insert(k.clone(), a.as_str().unwrap().into());
    }
    out.content = match &v["content"] {
        Value::Array(children) => Some(NodeContent::Children(children.iter().map(node).collect())),
        Value::Object(bytes) => Some(NodeContent::Bytes(hex(bytes["bytes"].as_str().unwrap()))),
        _ => None,
    };
    out
}

/// The real decryptor for the envelope's mapping and migration, with each
/// decrypt replaced by a recorder, as the generator replaces upstream's: it
/// notes the session address the part resolves to and returns a padded
/// message.
struct Recorder {
    inner: SignalDecryptor,
    message: Vec<u8>,
    parts: RefCell<Vec<Value>>,
}
impl Decryptor for Recorder {
    fn prepare_envelope(
        &self,
        node: &BinaryNode,
        author: &str,
        encrypted: bool,
    ) -> Result<Vec<messages::Error>, messages::Error> {
        self.inner.prepare_envelope(node, author, encrypted)
    }
    fn decrypt_direct(
        &self,
        author: &str,
        kind: MessageType,
        _: &[u8],
    ) -> Result<Vec<u8>, messages::Error> {
        let address = self
            .inner
            .direct
            .lid_mapping()
            .resolve_address(&Address::from_jid(author).map_err(messages::Error::Signal)?)
            .map_err(messages::Error::Signal)?;
        let kind = match kind {
            MessageType::PreKey => "pkmsg",
            MessageType::Signal => "msg",
        };
        self.parts
            .borrow_mut()
            .push(json!({"kind": "direct", "type": kind, "address": address.to_string()}));
        let mut padded = self.message.clone();
        padded.push(1);
        Ok(padded)
    }
    fn decrypt_group(
        &self,
        group: &str,
        author: &str,
        _: &[u8],
    ) -> Result<Vec<u8>, messages::Error> {
        self.parts
            .borrow_mut()
            .push(json!({"kind": "group", "group": group, "author": author}));
        let mut padded = self.message.clone();
        padded.push(1);
        Ok(padded)
    }
    fn process_distribution(
        &self,
        _: &str,
        _: &proto::message::SenderKeyDistributionMessage,
    ) -> Result<(), messages::Error> {
        Ok(())
    }
}

#[test]
fn hosted_envelopes_decrypt_on_upstreams_sessions() {
    let f = fixture();
    let (me, lid) = (f["me"].as_str().unwrap(), f["meLid"].as_str().unwrap());
    let setup = &f["decodeSetup"];
    let text = proto::Message {
        conversation: Some("hosted hello".into()),
        ..Default::default()
    };
    let skdm = proto::Message {
        sender_key_distribution_message: Some(proto::message::SenderKeyDistributionMessage {
            group_id: Some("120363000000000001@g.us".into()),
            axolotl_sender_key_distribution_message: Some(vec![0]),
        }),
        ..Default::default()
    };
    for case in f["decode"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let store = SqliteAuthStore::in_memory().unwrap();
        let inner = SignalDecryptor::new(store.clone());
        for pair in setup["mappings"].as_array().unwrap() {
            inner
                .direct
                .lid_mapping()
                .store_mappings(&[Mapping {
                    pn: pair["pn"].as_str().unwrap().into(),
                    lid: pair["lid"].as_str().unwrap().into(),
                }])
                .unwrap();
        }
        for (address, record) in setup["sessions"].as_object().unwrap() {
            store
                .set(&[KeyMutation::put(address, KeyValue::Session(record.clone()))])
                .unwrap();
        }
        let message = if matches!(id, "H6" | "H7") {
            &skdm
        } else {
            &text
        };
        let recorder = Recorder {
            inner,
            message: message.encode_to_vec(),
            parts: RefCell::default(),
        };
        let decrypted = messages::decrypt_node(&node(&case["stanza"]), me, lid, &recorder).unwrap();
        let envelope = decrypted.envelope;
        assert!(decrypted.mapping_errors.is_empty(), "{id}");
        assert_eq!(envelope.author, case["author"], "{id}");
        let key = envelope.message.key.as_ref().unwrap();
        let meta = &envelope.key_metadata;
        assert_eq!(
            json!({
                "remoteJid": key.remote_jid,
                "fromMe": key.from_me,
                "participant": key.participant,
                "remoteJidAlt": meta.remote_jid_alt,
                "participantAlt": meta.participant_alt,
                "addressingMode": meta.addressing_mode.as_str(),
            }),
            case["key"],
            "{id}"
        );
        assert_eq!(
            envelope.message.message_stub_type.map(i64::from),
            case["stub"].as_i64(),
            "{id}"
        );
        assert_eq!(Value::Array(recorder.parts.take()), case["parts"], "{id}");
        let mut cleaned = envelope.message.clone();
        messages::incoming::clean(&mut cleaned, me, lid).unwrap();
        let key = cleaned.key.as_ref().unwrap();
        assert_eq!(
            key.remote_jid.as_deref().unwrap_or_default(),
            case["cleaned"]["remoteJid"],
            "{id}"
        );
        assert_eq!(
            key.participant.as_deref().unwrap_or_default(),
            case["cleaned"]["participant"],
            "{id}"
        );
        assert_eq!(mapping_rows(&store), case["mappings"], "{id}");
        let sessions = store
            .transaction(|tx| tx.key_ids(KeyCategory::Session))
            .unwrap();
        assert_eq!(sessions, strings(&case["sessions"]), "{id}");
    }
}

fn pair(v: &Value) -> KeyPair {
    KeyPair::from_private(hex(v.as_str().unwrap()).try_into().unwrap())
}
/// A store holding the receiver's keys from the fixture.
fn receiver(keys: &Value) -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = Credentials::generate().unwrap();
    creds.signed_identity_key = pair(&keys["identity"]);
    creds.signed_pre_key = SignedKeyPair {
        key_pair: pair(&keys["signed"]),
        signature: hex(keys["signature"].as_str().unwrap()),
        key_id: keys["signedId"].as_u64().unwrap() as u32,
        timestamp_s: None,
    };
    creds.registration_id = keys["registration"].as_u64().unwrap() as u16;
    store.save_credentials(&creds).unwrap();
    store
}
fn rows(store: &SqliteAuthStore, expected: &Value) -> Value {
    let mut out = BTreeMap::new();
    for address in expected.as_object().unwrap().keys() {
        let present = !store
            .get(KeyCategory::Session, std::slice::from_ref(address))
            .unwrap()
            .is_empty();
        out.insert(address.clone(), present);
    }
    json!(out)
}

fn session_rows(store: &SqliteAuthStore) -> BTreeMap<String, Value> {
    let ids = store
        .transaction(|tx| tx.key_ids(KeyCategory::Session))
        .unwrap();
    store
        .get(KeyCategory::Session, &ids)
        .unwrap()
        .into_iter()
        .map(|(id, value)| match value {
            KeyValue::Session(value) => (id, value),
            _ => unreachable!(),
        })
        .collect()
}

#[test]
fn sessions_with_hosted_devices_follow_upstream() {
    for flow in fixture()["flows"].as_array().unwrap() {
        let name = flow["name"].as_str().unwrap();
        let store = receiver(&flow["receiver"]);
        let repo = Repository::new(store.clone());
        for (index, step) in flow["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{name} step {index} ({})", step["op"]);
            let jid = step["jid"].as_str().unwrap_or_default();
            match step["op"].as_str().unwrap() {
                "decrypt" => {
                    let kind = match step["type"].as_str().unwrap() {
                        "pkmsg" => MessageType::PreKey,
                        _ => MessageType::Signal,
                    };
                    let result =
                        repo.decrypt(jid, kind, &hex(step["ciphertext"].as_str().unwrap()));
                    match (&result, step["expect"]["ok"].as_str()) {
                        (Ok(plaintext), Some(expected)) => {
                            assert_eq!(to_hex(plaintext), expected, "{at}")
                        }
                        (Err(_), None) => {}
                        _ => panic!("{at}: {result:?}, upstream {}", step["expect"]),
                    }
                }
                "encrypt" => {
                    let before = session_rows(&store);
                    let result = repo.encrypt(jid, step["text"].as_str().unwrap().as_bytes());
                    let after = session_rows(&store);
                    let mut changed = before
                        .keys()
                        .chain(after.keys())
                        .filter(|id| before.get(*id) != after.get(*id))
                        .cloned()
                        .collect::<Vec<_>>();
                    changed.sort();
                    changed.dedup();
                    // The session it sent on: the row upstream's encrypt wrote.
                    assert_eq!(changed, strings(&step["changed"]), "{at}");
                    match (&result, step["expect"]["type"].as_str()) {
                        (Ok(encrypted), Some(kind)) => {
                            let ours = match encrypted.kind {
                                MessageType::PreKey => "pkmsg",
                                MessageType::Signal => "msg",
                            };
                            assert_eq!(ours, kind, "{at}");
                        }
                        (Err(Error::NoSession), None) => {
                            assert_eq!(step["expect"]["error"], "NO_SESSION", "{at}")
                        }
                        _ => panic!("{at}: {result:?}, upstream {}", step["expect"]),
                    }
                }
                "mapping" => repo
                    .lid_mapping()
                    .store_mappings(&[Mapping {
                        pn: step["pn"].as_str().unwrap().into(),
                        lid: step["lid"].as_str().unwrap().into(),
                    }])
                    .unwrap(),
                "migrate" => {
                    let result = repo
                        .migrate_session(
                            step["from"].as_str().unwrap(),
                            step["to"].as_str().unwrap(),
                        )
                        .unwrap();
                    assert_eq!(json!(result), step["result"], "{at}");
                }
                "deviceList" => store
                    .set(&[KeyMutation::put(
                        step["user"].as_str().unwrap(),
                        KeyValue::DeviceList(strings(&step["devices"])),
                    )])
                    .unwrap(),
                "validate" => assert_eq!(
                    repo.validate_session(jid).unwrap(),
                    step["exists"].as_bool().unwrap(),
                    "{at}"
                ),
                op => panic!("unknown step {op}"),
            }
            if let Some(expected) = step.get("rows").filter(|r| r.is_object()) {
                assert_eq!(rows(&store, expected), *expected, "{at}");
            }
        }
    }
}
