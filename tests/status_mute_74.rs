//! Upstream v7.4.0 #3394 (e7499287, c005143b): `status-mute.update` from
//! `userStatusMute` app-state actions, with the poster's other address read
//! once per batch from the LID store, and the `{ statusMute }` patch, as
//! upstream's own `processSyncAction`, `statusMuteAliases` and
//! `chatModificationToAppPatch` give them (tests/fixtures/status_mute_74.json,
//! written by scripts/generate-status-mute-fixtures-74.mjs).
use baileys_rs::{app_state::*, auth::Contact, proto, socket::Event};
use prost::Message as _;
use serde_json::{Value, json};
use std::collections::HashMap;

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/status_mute_74.json")).unwrap()
}

/// The generator's fake LID store: PN user to LID user.
const PAIRS: [(&str, &str); 2] = [("15550000001", "201"), ("15550000002", "202")];

/// What the socket's `status_mute_aliases` builds from the store's answers.
fn aliases(pns: &[String], lids: &[String]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for (pn, lid) in PAIRS {
        let (pn, lid) = (format!("{pn}@s.whatsapp.net"), format!("{lid}@lid"));
        if pns.contains(&pn) || lids.contains(&lid) {
            map.insert(pn.clone(), lid.clone());
            map.insert(lid, pn);
        }
    }
    map
}

#[test]
fn status_mutes_are_reported_with_the_stored_alias_as_upstream() {
    let me = Contact {
        id: "100@s.whatsapp.net".into(),
        lid: Some("101@lid".into()),
        name: Some("Me".into()),
        ..Default::default()
    };
    let cases = fixture();
    let cases = cases["cases"].as_array().unwrap();
    assert!(cases.len() >= 100);
    for (i, case) in cases.iter().enumerate() {
        let mutations: Vec<ChatMutation> = case["mutations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| ChatMutation {
                sync_action: proto::SyncActionData {
                    value: Some(
                        proto::SyncActionValue::decode(
                            unhex(m["action"].as_str().unwrap()).as_slice(),
                        )
                        .unwrap(),
                    ),
                    ..Default::default()
                },
                index: m["index"].clone(),
                operation: m["operation"].as_i64().unwrap() as i32,
            })
            .collect();
        // The store is read once, at the first status mute, for the batch.
        let (pns, lids) = status_mute_alias_queries(&mutations);
        let mut calls = vec![];
        if mutations.iter().any(is_status_mute) {
            if !pns.is_empty() {
                calls.push(json!({"fn": "getLIDsForPNs", "jids": pns, "useUSync": false}));
            }
            if !lids.is_empty() {
                calls.push(json!({"fn": "getPNsForLIDs", "jids": lids}));
            }
        }
        assert_eq!(json!(calls), case["calls"], "case {i} calls");
        let fail = case["fail"].as_bool().unwrap();
        let map = if fail {
            HashMap::new()
        } else {
            aliases(&pns, &lids)
        };
        let mut got = vec![];
        for mutation in &mutations {
            let actions = process_action(
                mutation,
                &mut ActionContext {
                    me: Some(&me),
                    initial_sync: false,
                    account_settings: None,
                },
            )
            .unwrap();
            for action in actions {
                let event = match action {
                    ActionEvent::StatusMute { id, muted } => Event::StatusMuteUpdated {
                        id_alt: map.get(&id).cloned(),
                        id,
                        muted,
                    },
                    ActionEvent::Chat(chat) => Event::ChatsUpdated(vec![*chat]),
                    other => panic!("case {i}: unexpected action {other:?}"),
                };
                for (name, data) in event.upstream().unwrap() {
                    got.push(json!({"event": name, "data": data}));
                }
            }
        }
        assert_eq!(json!(got), case["events"], "case {i} {}", case["mutations"]);
    }
}

#[test]
fn a_status_mute_patch_is_built_as_upstream() {
    let cases = fixture();
    let patches = cases["patches"].as_array().unwrap();
    assert!(patches.len() >= 80);
    for case in patches {
        let jid = case["jid"].as_str().unwrap();
        let Some(muted) = case["statusMute"].as_bool() else {
            // A non-boolean setting can't be expressed here.
            continue;
        };
        let got = chat_modification_patch(ChatModification::StatusMute(muted), jid, 1700000000123);
        match (&case["patch"], got) {
            (Value::Null, Err(error)) => {
                assert_eq!(case["error"]["message"], "Invalid status mute setting");
                assert_eq!(case["error"]["status"], 400);
                assert!(
                    matches!(error, Error::Modification("Invalid status mute setting")),
                    "{jid}"
                );
            }
            (expected, Ok(patch)) if !expected.is_null() => {
                assert_eq!(patch.name, expected["type"], "{jid}");
                assert_eq!(json!(patch.index), expected["index"], "{jid}");
                assert_eq!(patch.api_version, expected["apiVersion"], "{jid}");
                assert_eq!(patch.operation, expected["operation"], "{jid}");
                assert_eq!(
                    hex(&patch.sync_action.encode_to_vec()),
                    expected["action"],
                    "{jid}"
                );
            }
            (expected, got) => panic!("{jid}: expected {expected}, got {got:?}"),
        }
    }
}
