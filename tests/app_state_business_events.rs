//! Upstream master #3399 (c0a39ac0), the app-state part: `labels.sublist`,
//! `chat-notes.update`, `labels.reorder` and `quick-replies.update`, as
//! upstream's own `processSyncAction` gives them at b3c2d0c5
//! (tests/fixtures/app_state_business_events.json, written by
//! scripts/probe-app-state-business-events.mjs).
use baileys_rs::{app_state::*, auth::Contact, proto, socket::Event};
use prost::Message as _;
use serde_json::{Value, json};
fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
/// The socket's mapping of these actions to events (`apply_app_state_actions`).
fn event(action: ActionEvent) -> Event {
    match action {
        ActionEvent::LabelSublist(update) => Event::LabelSublistUpdated(update),
        ActionEvent::ChatNote(update) => Event::ChatNotesUpdated(update),
        ActionEvent::LabelsReordered(ids) => Event::LabelsReordered(ids),
        ActionEvent::QuickReply(update) => Event::QuickRepliesUpdated(update),
        ActionEvent::Chat(chat) => Event::ChatsUpdated(vec![*chat]),
        other => panic!("unexpected action {other:?}"),
    }
}
#[test]
fn business_sync_events_are_reported_as_upstream() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/app_state_business_events.json")).unwrap();
    let me = Contact {
        id: "100@s.whatsapp.net".into(),
        lid: Some("101@lid".into()),
        name: Some("Me".into()),
        ..Default::default()
    };
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 170);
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
            operation: case["operation"].as_i64().unwrap() as i32,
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
        reported += got.len();
        assert_eq!(
            json!(got),
            case["events"],
            "case {i} {} {}",
            case["index"],
            case["mode"]
        );
    }
    assert_eq!(reported, 74);
}
