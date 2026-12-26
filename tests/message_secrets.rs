//! `messages::secrets` against upstream 7.3.1's message-secret store, run by
//! `scripts/generate-message-secret-fixtures.mjs`: key ids, timers, revoked
//! keys, and store scenarios replayed on the real table, plain and encrypted.
use baileys_rs::{
    app_state::ChatMutation,
    auth::SqliteAuthStore,
    messages::secrets::{self, Store},
    proto,
};
use prost::Message as _;
use serde_json::Value;
use std::collections::BTreeMap;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/message_secrets.json")).unwrap()
}
fn text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}
fn key(v: &Value) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: text(&v["remoteJid"]),
        from_me: v["fromMe"].as_bool(),
        id: text(&v["id"]),
        participant: text(&v["participant"]),
    }
}
fn bytes(v: &Value) -> Vec<u8> {
    hex(v.as_str().unwrap())
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn to_hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn key_ids_escape_and_join_like_upstream() {
    let f = fixture();
    let cases = f["keyIds"].as_array().unwrap();
    assert!(cases.len() > 1000);
    for case in cases {
        assert_eq!(
            secrets::key_id(&key(&case["key"]), case["me"].as_str()),
            text(&case["id"]),
            "{case}"
        );
    }
    assert_eq!(secrets::escape_id_part("a_b:c%d/e"), "a%5fb%3ac%25d%2fe");
    assert_eq!(secrets::escape_id_part("\u{1}\u{1f} -@"), "%01%1f -@");
}

#[test]
fn disappearing_timers_come_from_the_content_context_info() {
    for case in fixture()["ephemeral"].as_array().unwrap() {
        let message = proto::Message::decode(bytes(&case["message"]).as_slice()).unwrap();
        assert_eq!(
            secrets::ephemeral_expiration(Some(&message)),
            case["expiration"].as_u64(),
            "{case}"
        );
    }
}

#[test]
fn revoked_keys_follow_admin_revokes() {
    for case in fixture()["revoked"].as_array().unwrap() {
        assert_eq!(
            secrets::revoked_key(
                &key(&case["revokeKey"]),
                &key(&case["targetKey"]),
                case["me"]["id"].as_str(),
                case["me"]["lid"].as_str()
            ),
            key(&case["key"]),
            "{case}"
        );
    }
}

fn replay(open: &dyn Fn() -> SqliteAuthStore) {
    let f = fixture();
    let map: BTreeMap<String, String> = f["lidMap"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(pn, lid)| (pn.clone(), lid.as_str().unwrap().to_owned()))
        .collect();
    let reverse: BTreeMap<String, String> = map
        .iter()
        .map(|(pn, lid)| (lid.clone(), pn.clone()))
        .collect();
    let alternate = |jid: &str| map.get(jid).or_else(|| reverse.get(jid)).cloned();
    for scenario in f["scenarios"].as_array().unwrap() {
        let name = scenario["name"].as_str().unwrap();
        let me = scenario["me"].as_str();
        let auth = open();
        let store = Store::new(auth.clone());
        for (n, step) in scenario["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{name}, step {n} ({})", step["op"]);
            match step["op"].as_str().unwrap() {
                "rememberMessages" => {
                    let messages: Vec<_> = step["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|m| proto::WebMessageInfo::decode(bytes(m).as_slice()).unwrap())
                        .collect();
                    store.remember_messages(&messages, me);
                }
                "remember" => {
                    let message =
                        proto::Message::decode(bytes(&step["message"]).as_slice()).unwrap();
                    store.remember(
                        &key(&step["key"]),
                        Some(&message),
                        step["timestampS"].as_u64(),
                        None,
                        me,
                    );
                }
                "get" => {
                    let got = store
                        .get(&key(&step["key"]), me, step["now"].as_u64().unwrap())
                        .map(|p| serde_json::json!({"secret": to_hex(&p.message_secret), "timestampS": p.timestamp_s}));
                    assert_eq!(got.unwrap_or(Value::Null), step["result"], "{at}");
                }
                "forget" => {
                    let keys: Vec<_> = step["keys"].as_array().unwrap().iter().map(key).collect();
                    store.forget(&keys, me, &alternate);
                }
                "forgetChat" => store.forget_chat(
                    step["jid"].as_str().unwrap(),
                    step["untilS"].as_i64(),
                    &alternate,
                ),
                "applySyncAction" => {
                    let mutation = ChatMutation {
                        sync_action: proto::SyncActionData {
                            value: step["action"].as_str().map(|a| {
                                proto::SyncActionValue::decode(hex(a).as_slice()).unwrap()
                            }),
                            ..Default::default()
                        },
                        index: step["index"].clone(),
                        operation: step["operation"].as_i64().unwrap() as i32,
                    };
                    store.apply_sync_action(&mutation, me, &alternate);
                }
                op => panic!("unknown step {op}"),
            }
            let expected = step["records"].as_object().unwrap();
            assert_eq!(
                auth.message_secret_ids().unwrap(),
                expected.keys().cloned().collect::<Vec<_>>(),
                "{at}"
            );
            for (id, record) in expected {
                let stored = auth.message_secret(id).unwrap().unwrap();
                assert_eq!(
                    serde_json::json!({"secret": to_hex(&stored.secret), "timestampS": stored.timestamp_s, "expiresAtS": stored.expires_at_s}),
                    *record,
                    "{at}: {id}"
                );
            }
        }
    }
}

#[test]
fn store_scenarios_replay_on_a_plain_table() {
    replay(&|| SqliteAuthStore::in_memory().unwrap());
}

#[test]
fn store_scenarios_replay_on_an_encrypted_table() {
    let temp = tempfile::tempdir().unwrap();
    let count = std::cell::Cell::new(0);
    replay(&|| {
        count.set(count.get() + 1);
        SqliteAuthStore::open_file_with_key(
            temp.path().join(format!("{}.sqlite3", count.get())),
            &[3; 32],
        )
        .unwrap()
    });
}

#[test]
fn a_history_batch_larger_than_a_chunk_is_stored_whole() {
    let auth = SqliteAuthStore::in_memory().unwrap();
    let store = Store::new(auth.clone());
    let messages: Vec<_> = (0..secrets::WRITE_CHUNK_SIZE * 2 + 7)
        .map(|i| proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some("200@s.whatsapp.net".into()),
                from_me: Some(false),
                id: Some(format!("M{i}")),
                ..Default::default()
            }),
            message: Some(proto::Message {
                message_context_info: Some(proto::MessageContextInfo {
                    message_secret: Some(vec![(i % 251) as u8; 32]),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            message_timestamp: Some(1000 + i as u64),
            ..Default::default()
        })
        .collect();
    store.remember_messages(&messages, Some("100@s.whatsapp.net"));
    assert_eq!(auth.message_secret_ids().unwrap().len(), messages.len());
}

#[test]
fn expiry_needs_a_send_time_and_an_explicit_zero_timer_is_none() {
    let status = proto::MessageKey {
        remote_jid: Some("status@broadcast".into()),
        from_me: Some(true),
        id: Some("S".into()),
        participant: None,
    };
    assert_eq!(secrets::expiry(&status, Some(0), None), None);
    assert_eq!(secrets::expiry(&status, Some(10), None), Some(10 + 86400));
    let auth = SqliteAuthStore::in_memory().unwrap();
    let store = Store::new(auth.clone());
    let chat = |id: &str| proto::MessageKey {
        remote_jid: Some("200@s.whatsapp.net".into()),
        from_me: Some(false),
        id: Some(id.into()),
        participant: None,
    };
    let timed = proto::Message {
        extended_text_message: Some(Box::new(proto::message::ExtendedTextMessage {
            text: Some("a".into()),
            context_info: Some(Box::new(proto::ContextInfo {
                expiration: Some(60),
                ..Default::default()
            })),
            ..Default::default()
        })),
        message_context_info: Some(proto::MessageContextInfo {
            message_secret: Some(vec![1; 32]),
            ..Default::default()
        }),
        ..Default::default()
    };
    store.remember(&chat("A"), Some(&timed), Some(100), None, None);
    store.remember(&chat("B"), Some(&timed), Some(100), Some(0), None);
    let expires = |id: &str| {
        auth.message_secret(&format!("200@s.whatsapp.net_200@s.whatsapp.net_{id}"))
            .unwrap()
            .unwrap()
            .expires_at_s
    };
    assert_eq!((expires("A"), expires("B")), (Some(160), None));
    // A stored secret that is not 32 bytes is a miss.
    auth.put_message_secrets(&[(
        "200@s.whatsapp.net_200@s.whatsapp.net_C".into(),
        baileys_rs::auth::MessageSecretRecord {
            secret: vec![1; 31],
            timestamp_s: None,
            expires_at_s: None,
        },
    )])
    .unwrap();
    assert!(store.get(&chat("C"), None, 1).is_none());
    assert!(store.get(&chat("A"), None, 1).is_some());
}
