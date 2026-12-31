//! Upstream 8cce3772 (#3288): what a REMOVE mutation reports, as upstream's
//! own `processSyncAction` gives it at b3c2d0c5
//! (tests/fixtures/app_state_removes.json, written by
//! scripts/probe-app-state-removes.mjs). A removed `lid_contact` clears the
//! name, as a removed `contact` does; other removals report nothing.
use baileys_rs::{app_state::*, auth::Contact, proto, socket::Event};
use prost::Message as _;
use serde_json::{Value, json};
fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
/// The socket's mapping (`apply_app_state_actions`).
fn event(action: ActionEvent) -> Event {
    match action {
        ActionEvent::ContactRemoved(id) => Event::ContactsUpdated(vec![Contact {
            id,
            ..Default::default()
        }]),
        other => panic!("unexpected action {other:?}"),
    }
}
#[test]
fn removals_are_reported_as_upstream() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/app_state_removes.json")).unwrap();
    let me = Contact {
        id: "100@s.whatsapp.net".into(),
        lid: Some("101@lid".into()),
        name: Some("Me".into()),
        ..Default::default()
    };
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 20);
    let mut reported = 0;
    for (i, case) in cases.iter().enumerate() {
        let action =
            proto::SyncActionValue::decode(unhex(case["action"].as_str().unwrap()).as_slice())
                .unwrap();
        let mutation = ChatMutation {
            sync_action: proto::SyncActionData {
                value: Some(action),
                ..Default::default()
            },
            index: case["index"].clone(),
            operation: proto::syncd_mutation::SyncdOperation::Remove as i32,
        };
        let initial = case["mode"] == "initial";
        let mut settings = baileys_rs::auth::AccountSettings::default();
        let actions = process_action(
            &mutation,
            &mut ActionContext {
                me: Some(&me),
                initial_sync: initial,
                account_settings: initial.then_some(&mut settings),
            },
        )
        .unwrap();
        let mut got = vec![];
        for action in actions {
            for (name, data) in event(action).upstream().unwrap() {
                got.push(json!({"event": name, "data": data}));
            }
        }
        let want: Vec<Value> = case["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| json!({"event": e["event"], "data": e["data"]}))
            .collect();
        reported += want.len();
        assert_eq!(json!(got), json!(want), "case {i} {}", case["index"]);
    }
    assert_eq!(reported, 8);
}
