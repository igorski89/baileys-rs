//! Upstream master #3291: `chats.clear`, `chats.lock-settings` and
//! `favorites.update`, from app-state actions, as upstream's own
//! `processSyncAction` and event buffer give them at 11fdcd7b
//! (tests/fixtures/app_state_chat_events.json, written by
//! scripts/probe-app-state-chat-events.mjs).
use baileys_rs::{
    socket::Event,
    app_state::*,
    auth::Contact,
    event_buffer::{Batch, Buffer},
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};
use std::time::Duration;
fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/app_state_chat_events.json")).unwrap()
}

/// The socket's mapping of these actions to events (`apply_app_state_actions`).
fn event(action: ActionEvent) -> Event {
    match action {
        ActionEvent::ClearChat(clear) => Event::ChatsCleared(clear),
        ActionEvent::LockSettings(settings) => Event::ChatLockSettingsUpdated(settings),
        ActionEvent::Favorites(ids) => Event::FavoritesUpdated(ids),
        ActionEvent::Lock(lock) => Event::ChatLocked(lock),
        ActionEvent::DeleteChats(ids) => Event::ChatsDeleted(ids),
        other => panic!("unexpected action {other:?}"),
    }
}

#[test]
fn clears_lock_settings_and_favorites_are_reported_as_upstream() {
    let me = Contact {
        id: "100@s.whatsapp.net".into(),
        lid: Some("101@lid".into()),
        name: Some("Me".into()),
        ..Default::default()
    };
    let cases = fixture();
    let cases = cases["actions"].as_array().unwrap();
    assert!(cases.len() >= 30);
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
            operation: 0,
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
        assert_eq!(json!(got), case["events"], "case {i} {}", case["index"]);
    }
}

fn names(batches: &[Batch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .map(|b| b.events.keys().cloned().collect())
        .collect()
}

#[test]
fn a_clear_waits_behind_the_buffered_messages_and_stars_after_it_wait_behind_it() {
    let cases = fixture();
    let expected = &cases["buffer"];
    let id = "15550000001@s.whatsapp.net";
    // A message buffered before a clear goes out first.
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    let mut out = vec![];
    out.extend(
        buffer
            .emit(
                "messages.upsert",
                json!({"messages":[{"key":{"remoteJid":id,"id":"A"}}],"type":"notify"}),
            )
            .unwrap(),
    );
    out.extend(
        buffer
            .emit(
                "chats.clear",
                json!({"id":id,"keepStarred":false,"messageRange":{"lastMessageTimestamp":1700000000}}),
            )
            .unwrap(),
    );
    out.extend(
        buffer
            .emit("chats.update", json!([{"id":id,"unreadCount":1}]))
            .unwrap(),
    );
    assert!(out.is_empty(), "nothing goes out while buffering");
    out.extend(buffer.flush().1);
    let mut got = names(&out);
    for batch in &mut got {
        batch.sort();
    }
    let want: Vec<Vec<String>> = expected[0]["seen"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| {
            let mut b: Vec<String> =
                serde_json::from_value(b.clone()).unwrap();
            b.sort();
            b
        })
        .collect();
    assert_eq!(got, want);

    // A star changed after a held clear waits behind it; other updates don't.
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    let mut out = vec![];
    for (event, payload) in [
        (
            "messages.update",
            json!([{"key":{"remoteJid":id,"id":"A"},"update":{"starred":true}}]),
        ),
        (
            "chats.clear",
            json!({"id":id,"keepStarred":true,"messageRange":{"lastMessageTimestamp":1700000000}}),
        ),
        (
            "messages.update",
            json!([{"key":{"remoteJid":id,"id":"B"},"update":{"starred":false}},{"key":{"remoteJid":id,"id":"C"},"update":{"status":3}}]),
        ),
        (
            "messages.update",
            json!([{"key":{"remoteJid":id,"id":"D"},"update":{"status":4}}]),
        ),
    ] {
        out.extend(buffer.emit(event, payload).unwrap());
    }
    assert!(out.is_empty());
    out.extend(buffer.flush().1);
    let got: Vec<Value> = out
        .iter()
        .map(|b| {
            let mut object = serde_json::Map::new();
            for (name, value) in &b.events {
                object.insert(name.clone(), value.clone());
            }
            Value::Object(object)
        })
        .collect();
    let want = &expected[1]["seen"];
    assert_eq!(got.len(), 3, "{got:?}");
    // Only the parts upstream decides: which update is in which batch, in order.
    let ids = |v: &Value| -> Vec<(String, Value)> {
        v.as_object()
            .unwrap()
            .iter()
            .flat_map(|(name, data)| match data.as_array() {
                Some(updates) => updates
                    .iter()
                    .map(|u| (name.clone(), json!([u["key"]["id"], u["update"]])))
                    .collect::<Vec<_>>(),
                None => vec![(name.clone(), data["keepStarred"].clone())],
            })
            .collect()
    };
    for (g, w) in got.iter().zip(want.as_array().unwrap()) {
        assert_eq!(ids(g), ids(w));
    }
}
