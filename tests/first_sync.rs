//! Upstream master #3524 (`first-sync-settings.test.ts`): the chat settings
//! of a first sync reach their chat, whatever order the history parts,
//! messages and flushes come in. The app below keeps the chats it gets, as
//! upstream's `makeApp`, with our event buffer and app-state actions.
use baileys_rs::{
    app_state::{ActionContext, ActionEvent, ChatMutation, process_action},
    auth::{AccountSettings, Contact},
    event_buffer::{Batch, Buffer},
    first_sync::{FirstSync, SeenChat},
    messages::own::ChatUpdate,
    proto,
};
use serde_json::{Map, Value, json};
use std::{collections::HashMap, time::Duration};

const CHAT: &str = "15555550201@s.whatsapp.net";
const OTHER: &str = "15555550202@s.whatsapp.net";

/// above 0 adds messages, 0 or nothing is read, below 0 is marked as unread
fn add_unread(count: f64, added: Option<f64>) -> f64 {
    match added {
        Some(added) if added > 0.0 => count.max(0.0) + added,
        Some(added) => added,
        None => 0.0,
    }
}

struct App {
    buffer: Buffer,
    sync: Option<FirstSync>,
    chats: HashMap<String, Map<String, Value>>,
    strays: Vec<String>,
    events: Vec<Vec<Value>>,
    live: bool,
}

impl App {
    fn new(max_chats: usize) -> Self {
        Self {
            buffer: Buffer::new(),
            sync: Some(FirstSync::new(max_chats)),
            chats: HashMap::new(),
            strays: vec![],
            events: vec![],
            live: false,
        }
    }

    fn put(&mut self, list: &Value) {
        let list = list.as_array().unwrap().clone();
        self.events.push(list.clone());
        for chat in list {
            let chat = chat.as_object().unwrap();
            let id = chat["id"].as_str().unwrap().to_owned();
            let old = self.chats.remove(&id).unwrap_or_default();
            let old_unread = old.get("unreadCount").and_then(Value::as_f64);
            let unread = if chat.contains_key("unreadCount") {
                Some(add_unread(
                    old_unread.unwrap_or(0.0),
                    chat["unreadCount"].as_f64(),
                ))
            } else {
                old_unread
            };
            let mut merged = old;
            merged.extend(chat.clone());
            match unread {
                Some(unread) => merged.insert("unreadCount".into(), json!(unread)),
                None => merged.remove("unreadCount"),
            };
            self.chats.insert(id, merged);
        }
    }

    fn deliver(&mut self, batches: Vec<Batch>) {
        for batch in batches {
            for (name, value) in &batch.events {
                match name.as_str() {
                    "messaging-history.set" => self.put(&value["chats"]),
                    "chats.upsert" | "chats.update" => self.put(value),
                    _ => {}
                }
                if name == "chats.update" {
                    for (chat, condition) in
                        value.as_array().unwrap().iter().zip(&batch.chat_conditions)
                    {
                        if condition.is_some() {
                            self.strays.push(chat["id"].as_str().unwrap().to_owned());
                        }
                    }
                }
            }
        }
    }

    fn emit_chats(&mut self, updates: Vec<ChatUpdate>) {
        let batches = self.buffer.emit_native_chat_updates(updates).unwrap();
        self.deliver(batches);
    }

    /// Upstream's `sync.sink`: the events of app-state changes.
    fn sink(&mut self, updates: Vec<ChatUpdate>) {
        let events = match self.sync.as_mut() {
            Some(sync) => sync.chat_updates(updates),
            None => vec![updates],
        };
        for updates in events {
            self.emit_chats(updates);
        }
    }

    fn delete(&mut self, ids: &[&str]) {
        if let Some(sync) = self.sync.as_mut() {
            sync.delete(ids.iter().copied());
        }
        let batches = self.buffer.emit("chats.delete", json!(ids)).unwrap();
        self.deliver(batches);
    }

    fn history(&mut self, chats: Vec<Value>) {
        let batches = self
            .buffer
            .emit(
                "messaging-history.set",
                json!({"chats": chats, "contacts": [], "messages": [], "isLatest": false}),
            )
            .unwrap();
        self.deliver(batches);
        let seen = chats
            .iter()
            .map(|chat| SeenChat {
                id: chat["id"].as_str().unwrap().to_owned(),
                last_message_recv_timestamp: chat["lastMessageRecvTimestamp"]
                    .as_f64()
                    .unwrap_or(0.0),
                ephemeral_setting_timestamp: chat["ephemeralSettingTimestamp"]
                    .as_f64()
                    .unwrap_or(0.0),
            })
            .collect::<Vec<_>>();
        let updates = self
            .sync
            .as_mut()
            .map(|sync| sync.add_chats(&seen))
            .unwrap_or_default();
        if !updates.is_empty() {
            self.emit_chats(updates);
        }
    }

    fn setting(&mut self, id: &str, kind: &str, value: proto::SyncActionValue) {
        let me = Contact {
            id: "15555550100@s.whatsapp.net".into(),
            ..Default::default()
        };
        let mutation = ChatMutation {
            sync_action: proto::SyncActionData {
                value: Some(value),
                ..Default::default()
            },
            index: json!([kind, id]),
            operation: 0,
        };
        // a change after the first sync, or by the app itself, has no options
        let mut settings = AccountSettings {
            unarchive_chats: true,
            ..Default::default()
        };
        let initial = !self.live;
        let events = process_action(
            &mutation,
            &mut ActionContext {
                me: Some(&me),
                initial_sync: initial,
                account_settings: initial.then_some(&mut settings),
            },
        )
        .unwrap();
        for event in events {
            if let ActionEvent::Chat(chat) = event {
                self.sink(vec![*chat]);
            }
        }
    }

    fn as_live(&mut self, work: impl FnOnce(&mut Self)) {
        self.live = true;
        work(self);
        self.live = false;
    }

    fn pin(&mut self, id: &str, pinned: bool, timestamp: i64) {
        self.setting(
            id,
            "pin_v1",
            proto::SyncActionValue {
                pin_action: Some(proto::sync_action_value::PinAction {
                    pinned: Some(pinned),
                }),
                timestamp: Some(timestamp),
                ..Default::default()
            },
        );
    }

    fn mute(&mut self, id: &str, end: i64) {
        self.setting(
            id,
            "mute",
            proto::SyncActionValue {
                mute_action: Some(proto::sync_action_value::MuteAction {
                    muted: Some(true),
                    mute_end_timestamp: Some(end),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
    }

    fn range(last: i64) -> Option<proto::sync_action_value::SyncActionMessageRange> {
        Some(proto::sync_action_value::SyncActionMessageRange {
            last_message_timestamp: Some(last),
            ..Default::default()
        })
    }

    fn archive(&mut self, id: &str, archived: bool, last: i64) {
        self.setting(
            id,
            "archive",
            proto::SyncActionValue {
                archive_chat_action: Some(proto::sync_action_value::ArchiveChatAction {
                    archived: Some(archived),
                    message_range: Self::range(last),
                }),
                ..Default::default()
            },
        );
    }

    fn read(&mut self, id: &str, read: bool, last: i64) {
        self.setting(
            id,
            "markChatAsRead",
            proto::SyncActionValue {
                mark_chat_as_read_action: Some(proto::sync_action_value::MarkChatAsReadAction {
                    read: Some(read),
                    message_range: Self::range(last),
                }),
                ..Default::default()
            },
        );
    }

    /// As processMessage: a message's chat update, then `addLive`.
    fn message(&mut self, id: &str, time: f64, from_me: bool, unarchived: bool) {
        let update = ChatUpdate {
            id: id.into(),
            conversation_timestamp: Some(time),
            archived: unarchived.then_some(false),
            read_only: unarchived.then_some(false),
            unread_count: (!from_me).then_some(1),
            ..Default::default()
        };
        self.live_update(update);
    }

    fn live_update(&mut self, update: ChatUpdate) {
        self.emit_chats(vec![update.clone()]);
        if let Some(sync) = self.sync.as_mut() {
            sync.add_live(&update);
        }
    }

    fn add_live(&mut self, update: ChatUpdate) {
        if let Some(sync) = self.sync.as_mut() {
            sync.add_live(&update);
        }
    }

    fn buffer(&mut self) {
        self.buffer.buffer(Duration::ZERO);
    }

    fn flush(&mut self) {
        let (_, batches) = self.buffer.flush();
        self.deliver(batches);
    }

    fn send_now(&mut self) {
        self.flush();
        self.buffer();
    }

    fn chat(&self, id: &str) -> &Map<String, Value> {
        &self.chats[id]
    }
}

fn app() -> App {
    let mut app = App::new(baileys_rs::first_sync::MAX_CHATS);
    app.buffer();
    app
}

fn number(chat: &Map<String, Value>, field: &str) -> f64 {
    chat.get(field).and_then(Value::as_f64).unwrap_or(0.0)
}

fn truthy(chat: &Map<String, Value>, field: &str) -> bool {
    chat.get(field).and_then(Value::as_bool).unwrap_or(false)
}

#[test]
fn settings_reach_a_chat_that_was_already_sent() {
    for at_once in [false, true] {
        let mut app = app();
        app.history(vec![json!({"id": CHAT})]);
        app.send_now();
        if at_once {
            app.flush();
        }
        app.pin(CHAT, true, 5);
        app.mute(CHAT, 7);
        app.flush();
        assert_eq!(number(app.chat(CHAT), "pinned"), 5.0, "{at_once}");
        assert_eq!(number(app.chat(CHAT), "muteEndTime"), 7.0, "{at_once}");
        assert!(app.strays.is_empty());
        assert_eq!(app.events.len(), if at_once { 3 } else { 2 }, "{at_once}");
    }
}

#[test]
fn settings_go_out_in_the_chat_when_it_comes_in_the_same_buffer() {
    let mut app = app();
    app.mute(CHAT, 7);
    app.history(vec![json!({"id": CHAT, "name": "Peer"})]);
    app.pin(CHAT, true, 5);
    app.flush();
    assert_eq!(
        app.events,
        // upstream also has `archived: false` from 70e11a9a (a synced pin
        // unarchives), which comes with #3397's round
        vec![vec![
            json!({"id": CHAT, "name": "Peer", "muteEndTime": 7.0, "pinned": 5.0})
        ]]
    );
}

#[test]
fn settings_go_out_together_after_a_later_history_part_that_is_not_held_back() {
    let mut app = app();
    app.mute(CHAT, 7);
    app.pin(CHAT, true, 5);
    app.mute(OTHER, 8);
    app.flush();
    assert!(app.events.is_empty());
    let part = vec![
        json!({"id": CHAT}),
        json!({"id": OTHER}),
        json!({"id": "3@lid"}),
    ];
    app.history(part.clone());
    app.history(part.clone());
    assert_eq!(app.events.len(), 3, "{:?}", app.events);
    assert_eq!(app.events[0], part);
    assert_eq!(app.events[2], part);
    let mut settings = app.events[1].clone();
    settings.sort_by_key(|c| c["id"].as_str().unwrap().to_owned());
    assert_eq!(
        settings,
        vec![
            json!({"id": CHAT, "muteEndTime": 7.0, "pinned": 5.0}),
            json!({"id": OTHER, "muteEndTime": 8.0}),
        ]
    );
}

#[test]
fn settings_do_not_archive_a_chat_again_after_a_message() {
    for from_me in [false, true] {
        let mut app = app();
        app.history(vec![json!({"id": CHAT, "lastMessageRecvTimestamp": 10})]);
        app.message(CHAT, 30.0, from_me, true);
        app.send_now();
        app.archive(CHAT, true, 20);
        app.flush();
        assert!(!truthy(app.chat(CHAT), "archived"), "{from_me}");
        app.archive(CHAT, true, 30);
        assert!(truthy(app.chat(CHAT), "archived"), "{from_me}");
    }
}

#[test]
fn settings_are_compared_with_the_newest_message_also_when_an_older_one_comes_later() {
    for from_me in [true, false] {
        let mut app = app();
        app.history(vec![json!({"id": CHAT, "lastMessageRecvTimestamp": 10})]);
        app.message(CHAT, 30.0, from_me, true);
        app.message(CHAT, 15.0, from_me, true);
        app.send_now();
        app.archive(CHAT, true, 20);
        app.flush();
        assert!(!truthy(app.chat(CHAT), "archived"), "{from_me}");
    }
}

#[test]
fn settings_still_mark_a_chat_as_read_when_the_message_is_older() {
    let mut app = app();
    app.read(CHAT, true, 20);
    app.message(CHAT, 15.0, false, true);
    app.send_now();
    app.history(vec![json!({"id": CHAT, "unreadCount": 3})]);
    app.flush();
    assert_eq!(number(app.chat(CHAT), "unreadCount"), 0.0);
}

#[test]
fn settings_mark_a_chat_as_read_unless_a_message_came_after_that() {
    let mut app = app();
    app.history(vec![
        json!({"id": CHAT, "lastMessageRecvTimestamp": 10, "unreadCount": 3}),
    ]);
    app.message(CHAT, 30.0, true, true);
    app.send_now();
    app.read(CHAT, true, 20);
    app.send_now();
    assert_eq!(number(app.chat(CHAT), "unreadCount"), 0.0);
    app.message(CHAT, 40.0, false, true);
    app.send_now();
    app.read(CHAT, true, 30);
    app.flush();
    assert_eq!(number(app.chat(CHAT), "unreadCount"), 1.0);
}

#[test]
fn settings_are_compared_with_a_message_received_before_the_last_history_part() {
    let mut app = app();
    app.message(CHAT, 30.0, false, true);
    app.history(vec![
        json!({"id": CHAT, "lastMessageRecvTimestamp": 10, "unreadCount": 3}),
    ]);
    app.read(CHAT, true, 20);
    app.flush();
    assert_eq!(number(app.chat(CHAT), "unreadCount"), 4.0);
}

#[test]
fn settings_do_not_archive_a_chat_that_comes_after_its_new_message() {
    let mut app = app();
    app.message(CHAT, 30.0, true, true);
    app.send_now();
    app.archive(CHAT, true, 20);
    app.history(vec![json!({"id": CHAT, "lastMessageRecvTimestamp": 10})]);
    app.flush();
    assert!(!truthy(app.chat(CHAT), "archived"));
}

#[test]
fn settings_wait_for_a_chat_that_only_had_a_new_message_so_far() {
    let mut app = app();
    app.message(CHAT, 15.0, true, true);
    app.send_now();
    app.mute(CHAT, 7);
    app.archive(CHAT, true, 20);
    app.send_now();
    assert_eq!(app.events.len(), 1);
    app.history(vec![json!({"id": CHAT, "lastMessageRecvTimestamp": 25})]);
    app.flush();
    assert_eq!(
        app.events[1],
        vec![json!({"id": CHAT, "lastMessageRecvTimestamp": 25, "muteEndTime": 7.0})]
    );
}

#[test]
fn settings_do_not_wait_any_longer_once_their_chat_has_a_newer_message() {
    let mut app = app();
    app.archive(CHAT, true, 20);
    app.read(CHAT, true, 20);
    app.mute(CHAT, 7);
    // the last history part comes long after the sync
    app.sync.as_mut().unwrap().finish();
    app.message(CHAT, 30.0, false, false);
    app.send_now();
    app.history(vec![
        json!({"id": CHAT, "lastMessageRecvTimestamp": 10, "unreadCount": 3}),
    ]);
    app.flush();
    assert_eq!(
        app.events[1],
        vec![
            json!({"id": CHAT, "lastMessageRecvTimestamp": 10, "unreadCount": 3, "muteEndTime": 7.0})
        ]
    );
}

#[test]
fn settings_go_out_with_the_live_values_their_chat_does_not_know_yet() {
    let mut app = app();
    app.mute(CHAT, 7);
    for i in 0..3 {
        app.as_live(|app| app.pin(CHAT, true, i));
    }
    app.message(CHAT, 30.0, true, true);
    app.send_now();
    app.history(vec![json!({"id": CHAT, "archived": true, "pinned": 0})]);
    app.flush();
    let chat = app.chat(CHAT);
    assert_eq!(number(chat, "muteEndTime"), 7.0);
    assert_eq!(number(chat, "pinned"), 2.0);
    assert!(!truthy(chat, "archived"));
}

#[test]
fn settings_leave_nothing_to_send_when_a_newer_message_was_all_there_is() {
    let mut app = app();
    app.read(CHAT, true, 20);
    app.message(CHAT, 30.0, false, false);
    app.flush();
    app.history(vec![json!({"id": CHAT})]);
    assert_eq!(app.events.len(), 2);
    app.archive(OTHER, true, 20);
    app.history(vec![json!({"id": OTHER, "lastMessageRecvTimestamp": 30})]);
    assert_eq!(app.events.len(), 3);
}

#[test]
fn settings_still_wait_when_the_message_is_an_own_or_an_older_one() {
    let mut app = app();
    app.read(CHAT, true, 20);
    app.archive(OTHER, true, 20);
    app.message(CHAT, 30.0, true, true);
    app.message(OTHER, 20.0, false, false);
    app.send_now();
    app.history(vec![
        json!({"id": CHAT, "unreadCount": 3}),
        json!({"id": OTHER}),
    ]);
    app.flush();
    assert_eq!(number(app.chat(CHAT), "unreadCount"), 0.0);
    assert!(truthy(app.chat(OTHER), "archived"));
}

#[test]
fn settings_do_not_mark_a_chat_as_unread_again_after_it_was_read() {
    let mut app = app();
    app.read(CHAT, false, 20);
    app.as_live(|app| app.read(CHAT, true, 20));
    app.flush();
    app.history(vec![json!({"id": CHAT, "unreadCount": 3})]);
    assert_eq!(number(app.chat(CHAT), "unreadCount"), 3.0);
}

#[test]
fn settings_win_over_a_live_setting_made_before_them() {
    for when in ["sent", "held back", "still to come"] {
        let mut app = app();
        if when != "still to come" {
            app.history(vec![json!({"id": CHAT})]);
        }
        if when == "sent" {
            app.send_now();
        }
        app.as_live(|app| app.pin(CHAT, true, 2000));
        app.as_live(|app| app.mute(CHAT, 7));
        app.pin(CHAT, false, 3000);
        if when == "still to come" {
            app.history(vec![json!({"id": CHAT})]);
        }
        app.flush();
        let chat = app.chat(CHAT);
        assert_eq!(chat.get("pinned"), Some(&Value::Null), "{when}");
        assert_eq!(number(chat, "muteEndTime"), 7.0, "{when}");
    }
}

#[test]
fn settings_go_out_with_the_newest_live_timer() {
    for newest in [
        json!({"ephemeralSettingTimestamp": 40}),
        json!({"conversationTimestamp": 40}),
    ] {
        let mut app = app();
        app.mute(CHAT, 7);
        let mut first = ChatUpdate {
            id: CHAT.into(),
            ephemeral_expiration: Some(Some(60)),
            ..Default::default()
        };
        first.ephemeral_setting_timestamp = newest["ephemeralSettingTimestamp"].as_f64();
        first.conversation_timestamp = newest["conversationTimestamp"].as_f64();
        app.add_live(first);
        app.add_live(ChatUpdate {
            id: CHAT.into(),
            ephemeral_expiration: Some(Some(20)),
            ephemeral_setting_timestamp: Some(20.0),
            ..Default::default()
        });
        app.flush();
        app.history(vec![
            json!({"id": CHAT, "ephemeralExpiration": 30, "ephemeralSettingTimestamp": 30}),
        ]);
        let chat = app.chat(CHAT);
        assert_eq!(number(chat, "muteEndTime"), 7.0, "{newest}");
        assert_eq!(number(chat, "ephemeralExpiration"), 60.0, "{newest}");
    }
}

#[test]
fn settings_go_out_with_a_live_timer_without_a_time_not_with_the_time_of_an_older_one() {
    for between in [true, false] {
        let mut app = app();
        app.mute(CHAT, 7);
        app.live_update(ChatUpdate {
            id: CHAT.into(),
            ephemeral_expiration: Some(Some(20)),
            ephemeral_setting_timestamp: Some(20.0),
            disappearing_mode: Some(Box::default()),
            ..Default::default()
        });
        if between {
            app.mute(CHAT, 8);
        }
        app.live_update(ChatUpdate {
            id: CHAT.into(),
            ephemeral_expiration: Some(Some(60)),
            ..Default::default()
        });
        app.flush();
        app.history(vec![
            json!({"id": CHAT, "ephemeralExpiration": 30, "ephemeralSettingTimestamp": 30}),
        ]);
        assert_eq!(
            app.events.last().unwrap(),
            &vec![
                json!({"id": CHAT, "muteEndTime": if between { 8.0 } else { 7.0 }, "ephemeralExpiration": 60})
            ],
            "{between}"
        );
    }
}

#[test]
fn settings_compare_a_live_timer_without_a_time_by_its_message() {
    for (time, expected) in [(40.0, 60.0), (20.0, 30.0)] {
        let mut app = app();
        app.mute(CHAT, 7);
        app.add_live(ChatUpdate {
            id: CHAT.into(),
            conversation_timestamp: Some(time),
            ephemeral_expiration: Some(Some(60)),
            ..Default::default()
        });
        app.add_live(ChatUpdate {
            id: CHAT.into(),
            conversation_timestamp: Some(50.0),
            archived: Some(false),
            ..Default::default()
        });
        app.flush();
        app.history(vec![
            json!({"id": CHAT, "ephemeralExpiration": 30, "ephemeralSettingTimestamp": 30}),
        ]);
        let chat = app.chat(CHAT);
        assert_eq!(number(chat, "muteEndTime"), 7.0, "{time}");
        assert!(!truthy(chat, "archived"), "{time}");
        assert_eq!(number(chat, "ephemeralExpiration"), expected, "{time}");
        let last = &app.events.last().unwrap()[0];
        assert!(last.get("conversationTimestamp").is_none(), "{last}");
    }
}

/// Rust-only: a live setting after a waiting one stays its own entry, so a
/// newer message that drops the older setting keeps the live one.
#[test]
fn a_live_setting_after_a_waiting_one_outlives_it() {
    let mut app = app();
    app.archive(CHAT, true, 20);
    app.as_live(|app| app.pin(CHAT, true, 5));
    app.message(CHAT, 30.0, true, true);
    // the live pin goes out before the chat, which comes with an older pin
    app.send_now();
    app.history(vec![json!({"id": CHAT, "pinned": 0})]);
    app.flush();
    let chat = app.chat(CHAT);
    assert_eq!(number(chat, "pinned"), 5.0);
    assert!(!truthy(chat, "archived"));
}

#[test]
fn settings_keep_the_time_of_a_live_timer_that_comes_again_without_one() {
    let mut app = app();
    app.mute(CHAT, 7);
    app.add_live(ChatUpdate {
        id: CHAT.into(),
        ephemeral_expiration: Some(Some(20)),
        ephemeral_setting_timestamp: Some(20.0),
        ..Default::default()
    });
    app.add_live(ChatUpdate {
        id: CHAT.into(),
        ephemeral_expiration: Some(Some(20)),
        ..Default::default()
    });
    app.flush();
    app.history(vec![
        json!({"id": CHAT, "ephemeralExpiration": 30, "ephemeralSettingTimestamp": 30}),
    ]);
    assert_eq!(
        app.events.last().unwrap(),
        &vec![json!({"id": CHAT, "muteEndTime": 7.0})]
    );
}

#[test]
fn settings_go_out_with_a_live_timer_only_when_the_chat_has_no_newer_one() {
    for (time, expected) in [(40.0, 40.0), (20.0, 30.0)] {
        let mut app = app();
        let live = ChatUpdate {
            id: CHAT.into(),
            ephemeral_expiration: Some(Some(time as u32)),
            ephemeral_setting_timestamp: Some(time),
            disappearing_mode: Some(Box::default()),
            ..Default::default()
        };
        app.mute(CHAT, 7);
        app.live_update(live);
        app.flush();
        // not held back
        app.history(vec![
            json!({"id": CHAT, "ephemeralExpiration": 30, "ephemeralSettingTimestamp": 30}),
        ]);
        let chat = app.chat(CHAT);
        assert_eq!(number(chat, "muteEndTime"), 7.0);
        assert_eq!(number(chat, "ephemeralExpiration"), expected);
        assert_eq!(number(chat, "ephemeralSettingTimestamp"), expected);
        let last = &app.events.last().unwrap()[0];
        assert_eq!(
            last.get("disappearingMode").is_some(),
            time == expected,
            "{time}"
        );
    }
}

#[test]
fn settings_do_not_bring_back_a_deleted_chat() {
    let mut app = app();
    app.mute(CHAT, 7);
    app.history(vec![json!({"id": OTHER})]);
    app.delete(&[CHAT, OTHER]);
    app.send_now();
    // the buffer leaves out a chat it has sent before
    app.history(vec![json!({"id": OTHER})]);
    app.mute(OTHER, 7);
    app.flush();
    app.history(vec![json!({"id": CHAT})]);
    let all: Vec<Value> = app.events.concat();
    assert_eq!(all, vec![json!({"id": CHAT})]);
}

#[test]
fn settings_do_not_wait_for_a_chat_that_was_deleted_after_them() {
    let mut app = app();
    app.mute(OTHER, 7);
    app.sync.as_mut().unwrap().finish();
    app.delete(&[OTHER]);
    app.history(vec![json!({"id": OTHER})]);
    app.flush();
    assert_eq!(app.events, vec![vec![json!({"id": OTHER})]]);
}

#[test]
fn settings_reach_a_chat_that_comes_again_after_it_was_deleted() {
    let mut app = app();
    app.history(vec![json!({"id": OTHER})]);
    app.send_now();
    app.delete(&[CHAT, OTHER]);
    app.history(vec![json!({"id": CHAT})]);
    let batches = app
        .buffer
        .emit("chats.upsert", json!([{"id": OTHER}]))
        .unwrap();
    app.deliver(batches);
    app.mute(CHAT, 7);
    app.mute(OTHER, 8);
    app.flush();
    assert_eq!(
        app.events[1..].to_vec(),
        vec![
            vec![json!({"id": CHAT, "muteEndTime": 7.0})],
            vec![json!({"id": OTHER, "muteEndTime": 8.0})],
        ]
    );
}

#[test]
fn chats_are_forgotten_once_the_sync_is_done_and_what_waits_once_the_socket_ends() {
    let mut app = app();
    app.history(vec![json!({"id": CHAT})]);
    app.mute(OTHER, 7);
    app.send_now();
    app.sync.as_mut().unwrap().finish();
    app.mute(CHAT, 7);
    app.flush();
    assert_eq!(app.events.len(), 1);
    // the socket ends
    app.sync = None;
    app.history(vec![json!({"id": OTHER}), json!({"id": CHAT})]);
    assert_eq!(app.events.len(), 2);
}

#[test]
fn settings_beyond_the_chat_limit_are_left_to_the_event_buffer() {
    let mut app = App::new(1);
    app.buffer();
    app.history(vec![
        json!({"id": OTHER}),
        json!({"id": CHAT, "lastMessageRecvTimestamp": 30}),
    ]);
    app.mute(OTHER, 8);
    app.mute(CHAT, 7);
    app.archive(CHAT, true, 20);
    app.flush();
    assert_eq!(
        app.events,
        vec![vec![
            json!({"id": OTHER, "muteEndTime": 8.0}),
            json!({"id": CHAT, "lastMessageRecvTimestamp": 30, "muteEndTime": 7.0}),
        ]]
    );
}

#[test]
fn settings_at_the_limit_keep_their_order_and_know_the_messages_of_their_chat() {
    let mut app = App::new(1);
    app.buffer();
    app.mute(CHAT, 6);
    app.history(vec![json!({"id": OTHER})]);
    app.message(CHAT, 30.0, true, true);
    app.archive(CHAT, true, 20);
    app.mute(CHAT, 7);
    app.history(vec![json!({"id": CHAT})]);
    app.flush();
    assert_eq!(number(app.chat(CHAT), "muteEndTime"), 7.0);
    assert!(!truthy(app.chat(CHAT), "archived"));
}

#[test]
fn ten_thousand_chats_are_remembered_at_most() {
    let mut app = app();
    app.history(
        (0..10_001)
            .map(|i| json!({"id": format!("{i}@lid")}))
            .collect(),
    );
    app.send_now();
    app.mute("9999@lid", 7);
    app.mute("10000@lid", 7);
    app.flush();
    // the buffer has sent the last chat, so it keeps the setting
    assert_eq!(
        app.events.last().unwrap(),
        &vec![json!({"id": "9999@lid", "muteEndTime": 7.0})]
    );
}

/// The same numbers for the same seed (mulberry32), as upstream's test.
struct Random(i32);
impl Random {
    fn next(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x6d2b79f5);
        let seed = self.0;
        let mut t = (seed ^ ((seed as u32) >> 15) as i32).wrapping_mul(1 | seed);
        t = t.wrapping_add((t ^ ((t as u32) >> 7) as i32).wrapping_mul(61 | t)) ^ t;
        ((t ^ ((t as u32) >> 14) as i32) as u32) as f64 / 4294967296.0
    }
    fn pick(&mut self, n: usize) -> usize {
        (self.next() * n as f64).floor() as usize
    }
}

#[derive(Default, Clone)]
struct Model {
    history_time: i64,
    there: bool,
    received: i64,
    live: i64,
    range: i64,
    pinned: i64,
    mute: i64,
    archived: bool,
    unread: f64,
    read_held: bool,
    unread_held: bool,
    count_open: bool,
}

fn run_random_sync(seed: i32, flushed: bool, mixed: bool) -> [usize; 5] {
    let mut random = Random(seed);
    let mut app = App::new(baileys_rs::first_sync::MAX_CHATS);
    let ids: Vec<String> = ["1", "2", "3"]
        .iter()
        .map(|n| format!("1555555020{n}@s.whatsapp.net"))
        .collect();
    // the phone made its history before the connection opened, but parts of
    // it come later
    let mut model: Vec<Model> = ids
        .iter()
        .map(|_| {
            let history_time = 60 + random.pick(5) as i64 * 10;
            Model {
                history_time,
                received: history_time,
                unread: 3.0,
                ..Default::default()
            }
        })
        .collect();
    fn add_history(app: &mut App, model: &mut [Model], ids: &[String], n: usize) {
        let time = model[n].history_time;
        app.history(vec![json!({
            "id": ids[n], "conversationTimestamp": time,
            "lastMessageRecvTimestamp": time, "unreadCount": 3
        })]);
        model[n].there = true;
    }
    let mut now = 100;
    app.buffer();
    for _ in 0..25 {
        now += 10;
        let n = random.pick(ids.len());
        let id = ids[n].clone();
        // a later setting knows at least the messages of the one before it
        let range = model[n].range.max(now - random.pick(6) as i64 * 10);
        model[n].range = range;
        let kind = random.pick(8);
        let flush_due = random.next() < 0.4;
        let buffer_due = random.next() < 0.5;
        let live = mixed && random.next() < 0.3;
        let set = |app: &mut App, work: &dyn Fn(&mut App)| {
            if live {
                app.live = true;
                work(app);
                app.live = false;
            } else {
                work(app);
            }
        };
        if kind == 0 && !model[n].there {
            add_history(&mut app, &mut model, &ids, n);
        } else if kind == 1 {
            let pinned = if random.pick(2) != 0 { now } else { 0 };
            model[n].pinned = pinned;
            set(&mut app, &|app| app.pin(&id, pinned != 0, now));
            // upstream's model unarchives a pinned chat here, for 70e11a9a
            // (a synced pin unarchives), which comes with #3397's round
        } else if kind == 2 {
            model[n].mute = now;
            set(&mut app, &|app| app.mute(&id, now));
        } else if kind == 3 {
            let archived = random.pick(2) != 0;
            set(&mut app, &|app| app.archive(&id, archived, range));
            let chat = &mut model[n];
            if live || !archived || range >= chat.received.max(chat.live) {
                chat.archived = archived;
            }
        } else if kind == 4 {
            let read = random.pick(2) != 0;
            set(&mut app, &|app| app.read(&id, read, range));
            let held = app.buffer.is_buffering();
            let chat = &mut model[n];
            if live || range >= chat.received {
                chat.unread = if read { 0.0 } else { -1.0 };
                chat.read_held = held;
                // Rust-only: a read on a held mark-unread is upstream's
                // "neutralized" count, `unreadCount: undefined`, which an
                // object spread takes as read but JSON can't carry, so the
                // count is left open (SHORTCOMINGS.md)
                chat.count_open |= read && !live && chat.unread_held;
                chat.unread_held = held && !read;
                // the count of a chat that comes later doesn't say which
                // messages were read, and a live read adds to a held one
                chat.count_open |= !chat.there || live;
            }
        } else if kind == 5 {
            let from_me = random.pick(2) != 0;
            app.message(&id, now as f64, from_me, true);
            let chat = &mut model[n];
            chat.live = now;
            chat.archived = false;
            if !from_me {
                chat.received = now;
                chat.unread = add_unread(chat.unread, Some(1.0));
                // a read and a new message sent together are one added
                // message, so the count starts from the old one
                chat.count_open |= chat.read_held;
            }
        }
        if flushed && flush_due {
            app.flush();
            for held in model.iter_mut() {
                held.read_held = false;
                held.unread_held = false;
            }
        }
        if flushed && buffer_due {
            app.buffer();
        }
    }
    app.flush();
    // the rest of the history
    for n in 0..model.len() {
        if !model[n].there {
            add_history(&mut app, &mut model, &ids, n);
        }
    }
    app.flush();
    app.buffer.destroy();
    let mut wrong = [0, 0, 0, 0, app.strays.len()];
    for (n, chat) in model.iter().enumerate() {
        let got = &app.chats[&ids[n]];
        if number(got, "pinned") as i64 != chat.pinned {
            wrong[0] += 1;
        }
        if number(got, "muteEndTime") as i64 != chat.mute {
            wrong[1] += 1;
        }
        if truthy(got, "archived") != chat.archived {
            wrong[2] += 1;
        }
        if !chat.count_open && number(got, "unreadCount") != chat.unread {
            wrong[3] += 1;
        }
    }
    wrong
}

#[test]
fn settings_end_the_same_in_random_orders() {
    for (flushed, mixed) in [(false, false), (true, false), (false, true), (true, true)] {
        for seed in 1..=200 {
            assert_eq!(
                run_random_sync(seed, flushed, mixed),
                [0; 5],
                "seed {seed}, flushed {flushed}, mixed {mixed} (pinned, muted, archived, unread, strays)"
            );
        }
    }
}
