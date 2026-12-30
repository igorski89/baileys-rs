//! Upstream master #3520 (`event-buffer.unread.test.ts`) and #3527: a chat
//! read while buffering goes out on its own before the messages after it, a
//! message is taken off the count once, and only an applied update cancels a
//! chat's deletion.
use baileys_rs::event_buffer::*;
use serde_json::{Value, json};
use std::time::Duration;
#[path = "support/json_numbers.rs"]
mod numbers;

const CHAT: &str = "123@s.whatsapp.net";

fn key(id: &str) -> Value {
    json!({"remoteJid": CHAT, "id": id, "fromMe": false})
}

#[derive(Clone, Copy)]
enum Step {
    Message,
    Read,
    MarkedUnread,
    Receipt(usize),
}
use Step::*;

/// Each `chats.update` entry's unread count, in delivery order.
fn counts(batches: &[Batch]) -> Vec<Option<f64>> {
    let mut out = vec![];
    for batch in batches {
        if let Some(Value::Array(chats)) = batch.events.get("chats.update") {
            // apps can write all entries of an event at once
            assert_eq!(chats.len(), 1, "{chats:?}");
            out.extend(chats.iter().map(|c| c["unreadCount"].as_f64()));
        }
    }
    out
}

/// What an app that had 7 has after the updates, adding counts above 0.
fn app_count(updates: &[Option<f64>]) -> f64 {
    updates
        .iter()
        .flatten()
        .fold(7.0, |app, &n| if n > 0.0 { app.max(0.0) + n } else { n })
}

fn run(steps: &[Step], buffered: bool) -> Vec<Option<f64>> {
    let mut buffer = Buffer::new();
    let mut out = vec![];
    if buffered {
        buffer.buffer(Duration::ZERO);
    }
    let mut n = 0;
    for step in steps {
        let mut emit =
            |event: &str, payload: Value| out.extend(buffer.emit(event, payload).unwrap());
        match *step {
            Message => {
                let id = format!("M{n}");
                n += 1;
                let message = json!({"key": key(&id), "message": {"conversation": id}, "messageTimestamp": n});
                emit(
                    "messages.upsert",
                    json!({"messages": [message], "type": "notify"}),
                );
                emit(
                    "chats.update",
                    json!([{"id": CHAT, "unreadCount": 1, "conversationTimestamp": n, "messages": [{"message": message}]}]),
                );
            }
            Receipt(i) => emit(
                "messages.update",
                json!([{"key": key(&format!("M{i}")), "update": {"status": 4}}]),
            ),
            Read => emit("chats.update", json!([{"id": CHAT, "unreadCount": 0}])),
            MarkedUnread => emit("chats.update", json!([{"id": CHAT, "unreadCount": -1}])),
        }
    }
    out.extend(buffer.flush().1);
    counts(&out)
}

#[test]
fn the_unread_count_of_a_chat_in_one_flush() {
    let cases: &[(&str, &[Step], &[f64], f64)] = &[
        ("messages", &[Message, Message, Message], &[3.0], 10.0),
        ("a read", &[Read], &[0.0], 0.0),
        (
            "a read after messages",
            &[Message, Message, Message, Read],
            &[0.0],
            0.0,
        ),
        (
            "messages after a read",
            &[Read, Message, Message],
            &[0.0, 2.0],
            2.0,
        ),
        (
            "a read between messages",
            &[Message, Message, Read, Message],
            &[0.0, 1.0],
            1.0,
        ),
        (
            "the last of two reads",
            &[Message, Read, Message, Read, Message, Message],
            &[0.0, 2.0],
            2.0,
        ),
        ("marked unread", &[MarkedUnread], &[-1.0], -1.0),
        (
            "marked unread after messages",
            &[Message, Message, MarkedUnread],
            &[-1.0],
            -1.0,
        ),
        (
            "marked unread after a read",
            &[Message, Read, MarkedUnread],
            &[-1.0],
            -1.0,
        ),
        (
            "a read after marked unread",
            &[MarkedUnread, Read],
            &[0.0],
            0.0,
        ),
        (
            "messages after a read and marked unread",
            &[Read, MarkedUnread, Message],
            &[0.0, 1.0],
            1.0,
        ),
    ];
    for (name, steps, updates, count) in cases {
        let buffered = run(steps, true);
        let expected: Vec<_> = updates.iter().map(|n| Some(*n)).collect();
        assert_eq!(buffered, expected, "{name}");
        assert_eq!(app_count(&buffered), *count, "{name}");
        assert_eq!(app_count(&run(steps, false)), *count, "{name} unbuffered");
    }
}

#[test]
fn a_late_receipt_for_a_message_from_before_the_read_does_not_lower_it() {
    let steps = [Message, Message, Read, Message, Receipt(0), Receipt(1)];
    assert_eq!(run(&steps, true), [Some(0.0), Some(1.0)]);
    let mut more = steps.to_vec();
    more.push(Receipt(2));
    assert_eq!(run(&more, true), [Some(0.0)]);
}

#[test]
fn receipts_still_lower_it_when_the_chat_was_not_read() {
    assert_eq!(run(&[Message, Message, Receipt(0)], true), [Some(1.0)]);
    assert_eq!(run(&[Message, Receipt(0)], true), [None]);
}

#[test]
fn two_receipts_for_one_message_lower_it_once() {
    assert_eq!(
        run(&[Message, Message, Receipt(0), Receipt(0)], true),
        [Some(1.0)]
    );
    assert_eq!(
        run(&[Read, Message, Message, Receipt(0), Receipt(0)], true),
        [Some(0.0), Some(1.0)]
    );
}

#[test]
fn two_receipts_lower_it_once_also_when_the_phone_sent_the_message_again() {
    let mut buffer = Buffer::new();
    let mut out = vec![];
    buffer.buffer(Duration::ZERO);
    let upsert = |id: &str, request: bool| {
        let mut payload = json!({"messages": [{"key": key(id), "message": {"conversation": id}}], "type": "notify"});
        if request {
            payload["requestId"] = json!("request");
        }
        payload
    };
    for id in ["M0", "M1"] {
        out.extend(buffer.emit("messages.upsert", upsert(id, false)).unwrap());
        out.extend(
            buffer
                .emit("chats.update", json!([{"id": CHAT, "unreadCount": 1}]))
                .unwrap(),
        );
    }
    let receipt = json!([{"key": key("M0"), "update": {"status": 4}}]);
    out.extend(buffer.emit("messages.update", receipt.clone()).unwrap());
    out.extend(buffer.emit("messages.upsert", upsert("M0", true)).unwrap());
    out.extend(buffer.emit("messages.update", receipt).unwrap());
    out.extend(buffer.flush().1);
    assert_eq!(counts(&out), [Some(1.0)]);
}

#[test]
fn a_read_and_messages_after_it_go_out_as_the_read_then_everything_else() {
    const OTHER: &str = "456@s.whatsapp.net";
    let message =
        |id: &str| json!({"key": key(id), "message": {"conversation": id}, "messageTimestamp": 1});
    let fill = |buffer: &mut Buffer| {
        buffer.buffer(Duration::ZERO);
        for (event, payload) in [
            (
                "messages.upsert",
                json!({"messages": [message("M1")], "type": "notify"}),
            ),
            (
                "chats.update",
                json!([{"id": CHAT, "unreadCount": 1, "archived": true}]),
            ),
            ("chats.update", json!([{"id": CHAT, "unreadCount": 0}])),
            (
                "messages.upsert",
                json!({"messages": [message("M2")], "type": "notify"}),
            ),
            (
                "chats.update",
                json!([{"id": CHAT, "unreadCount": 1, "conversationTimestamp": 5}]),
            ),
            ("chats.update", json!([{"id": OTHER, "unreadCount": 0}])),
        ] {
            assert!(buffer.emit(event, payload).unwrap().is_empty());
        }
    };
    let mut buffer = Buffer::new();
    fill(&mut buffer);
    let batches = buffer.flush().1;
    let events: Vec<Value> = batches
        .iter()
        .map(|b| serde_json::to_value(&b.events).unwrap())
        .collect();
    assert_eq!(
        numbers::canonical(&json!(events)),
        numbers::canonical(&json!([
            json!({"chats.update": [{"id": CHAT, "unreadCount": 0}]}),
            json!({
                "chats.update": [
                    {"id": CHAT, "unreadCount": 1, "archived": true, "conversationTimestamp": 5},
                    {"id": OTHER, "unreadCount": 0}
                ],
                "messages.upsert": {"messages": [message("M1"), message("M2")], "type": "notify"}
            }),
        ]))
    );
    // The next flush starts anew.
    buffer.buffer(Duration::ZERO);
    buffer
        .emit("chats.update", json!([{"id": CHAT, "unreadCount": 1}]))
        .unwrap();
    assert_eq!(counts(&buffer.flush().1), [Some(1.0)]);
}

#[test]
fn a_chat_that_arrives_counts_from_the_read() {
    for event in ["chats.upsert", "messaging-history.set"] {
        for before in [true, false] {
            let count_after = |counts: &[i64]| {
                let mut buffer = Buffer::new();
                buffer.buffer(Duration::ZERO);
                let bring = |buffer: &mut Buffer| {
                    let chats = json!([{"id": CHAT, "unreadCount": 5}]);
                    let payload = if event == "chats.upsert" {
                        chats
                    } else {
                        json!({"chats": chats, "contacts": [], "messages": []})
                    };
                    buffer.emit(event, payload).unwrap();
                };
                if before {
                    bring(&mut buffer);
                }
                for n in counts {
                    buffer
                        .emit("chats.update", json!([{"id": CHAT, "unreadCount": n}]))
                        .unwrap();
                }
                if !before {
                    bring(&mut buffer);
                }
                let mut seen = vec![];
                for batch in buffer.flush().1 {
                    assert!(!batch.events.contains_key("chats.update"), "{event}");
                    let chats = match batch.events.get(event) {
                        Some(Value::Array(chats)) => chats.clone(),
                        Some(set) => set["chats"].as_array().cloned().unwrap_or_default(),
                        None => vec![],
                    };
                    seen.extend(chats.iter().map(|c| c["unreadCount"].as_f64()));
                }
                seen
            };
            assert_eq!(count_after(&[1]), [Some(6.0)], "{event} {before}");
            assert_eq!(count_after(&[0]), [Some(0.0)], "{event} {before}");
            assert_eq!(count_after(&[1, 0, 1, 1]), [Some(2.0)], "{event} {before}");
        }
    }
}

#[test]
fn a_chat_deleted_after_the_read_starts_anew() {
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    buffer
        .emit("chats.update", json!([{"id": CHAT, "unreadCount": 0}]))
        .unwrap();
    buffer.emit("chats.delete", json!([CHAT])).unwrap();
    buffer
        .emit("chats.update", json!([{"id": CHAT, "unreadCount": 1}]))
        .unwrap();
    assert_eq!(counts(&buffer.flush().1), [Some(1.0)]);
}

/// Upstream master #3527: a setting still waiting for its chat, or one whose
/// condition failed, leaves the chat's deletion in place; an applied one
/// cancels it.
#[test]
fn only_an_applied_update_cancels_a_chat_delete() {
    let waiting = || ChatUpdate {
        data: json!({"id": CHAT, "archived": true}),
        condition: Some(Condition::new(|_| None)),
    };
    let failed = || ChatUpdate {
        data: json!({"id": CHAT, "archived": true}),
        condition: Some(Condition::new(|_| Some(false))),
    };
    let applied = || ChatUpdate {
        data: json!({"id": CHAT, "archived": true}),
        condition: None,
    };
    let deletes = |update: ChatUpdate| {
        let mut buffer = Buffer::new();
        buffer.buffer(Duration::ZERO);
        buffer.emit("chats.delete", json!([CHAT])).unwrap();
        buffer.emit_chat_updates(vec![update]).unwrap();
        buffer
            .flush()
            .1
            .iter()
            .any(|b| b.events.contains_key("chats.delete"))
    };
    assert!(deletes(waiting()));
    assert!(deletes(failed()));
    assert!(!deletes(applied()));

    // A setting that waited applies when history brings its chat, and that
    // cancels the delete.
    let mut buffer = Buffer::new();
    buffer.buffer(Duration::ZERO);
    let ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = ready.clone();
    buffer.emit("chats.delete", json!([CHAT])).unwrap();
    buffer
        .emit_chat_updates(vec![ChatUpdate {
            data: json!({"id": CHAT, "archived": true}),
            condition: Some(Condition::new(move |_| {
                flag.load(std::sync::atomic::Ordering::SeqCst)
                    .then_some(true)
            })),
        }])
        .unwrap();
    ready.store(true, std::sync::atomic::Ordering::SeqCst);
    buffer
        .emit(
            "messaging-history.set",
            json!({"chats": [{"id": CHAT}], "contacts": [], "messages": []}),
        )
        .unwrap();
    let batches = buffer.flush().1;
    assert!(
        !batches
            .iter()
            .any(|b| b.events.contains_key("chats.delete"))
    );
}

/// A revealed scheduled message is counted when its placeholder came, so its
/// receipt takes it off only if that was after the read.
#[test]
fn a_revealed_message_is_taken_off_only_if_its_placeholder_came_after_the_read() {
    let upsert = |id: &str, message: Value| json!({"messages": [{"key": key(id), "message": message, "messageTimestamp": 1}], "type": "notify"});
    let count = |id: &str| json!([{"id": CHAT, "unreadCount": 1, "messages": [{"message": {"key": key(id)}}]}]);
    let placeholder = json!({"conditionalRevealMessage": {"encPayload": "AA=="}});
    for read_first in [false, true] {
        let mut buffer = Buffer::new();
        let mut out = vec![];
        buffer.buffer(Duration::ZERO);
        let read = json!([{"id": CHAT, "unreadCount": 0}]);
        if read_first {
            out.extend(buffer.emit("chats.update", read.clone()).unwrap());
        }
        out.extend(
            buffer
                .emit("messages.upsert", upsert("scheduled", placeholder.clone()))
                .unwrap(),
        );
        out.extend(buffer.emit("chats.update", count("scheduled")).unwrap());
        if !read_first {
            out.extend(buffer.emit("chats.update", read).unwrap());
        }
        out.extend(
            buffer
                .emit(
                    "messages.upsert",
                    upsert("other", json!({"conversation": "other"})),
                )
                .unwrap(),
        );
        out.extend(buffer.emit("chats.update", count("other")).unwrap());
        out.extend(
            buffer
                .emit(
                    "messages.upsert",
                    upsert("scheduled", json!({"conversation": "revealed"})),
                )
                .unwrap(),
        );
        out.extend(
            buffer
                .emit(
                    "messages.update",
                    json!([{"key": key("scheduled"), "update": {"status": 4}}]),
                )
                .unwrap(),
        );
        out.extend(buffer.flush().1);
        // one message is left either way: the other one
        assert_eq!(
            counts(&out),
            [Some(0.0), Some(1.0)],
            "read first: {read_first}"
        );
    }

    // Its placeholder went out before the read: the receipt leaves the count.
    let mut buffer = Buffer::new();
    let mut out = vec![];
    buffer.buffer(Duration::ZERO);
    out.extend(
        buffer
            .emit("messages.upsert", upsert("scheduled", placeholder))
            .unwrap(),
    );
    out.extend(buffer.emit("chats.update", count("scheduled")).unwrap());
    out.extend(buffer.flush().1);
    buffer.buffer(Duration::ZERO);
    out.extend(
        buffer
            .emit("chats.update", json!([{"id": CHAT, "unreadCount": 0}]))
            .unwrap(),
    );
    out.extend(
        buffer
            .emit(
                "messages.upsert",
                upsert("other", json!({"conversation": "other"})),
            )
            .unwrap(),
    );
    out.extend(buffer.emit("chats.update", count("other")).unwrap());
    out.extend(
        buffer
            .emit(
                "messages.upsert",
                upsert("scheduled", json!({"conversation": "revealed"})),
            )
            .unwrap(),
    );
    out.extend(
        buffer
            .emit(
                "messages.update",
                json!([{"key": key("scheduled"), "update": {"status": 4}}]),
            )
            .unwrap(),
    );
    out.extend(buffer.flush().1);
    assert_eq!(counts(&out), [Some(1.0), Some(0.0), Some(1.0)]);
}
