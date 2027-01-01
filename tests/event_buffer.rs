use baileys_rs::{app_state, event_buffer::*};
use serde_json::{Value, json};
use std::time::Duration;
#[path = "support/json_numbers.rs"]
mod numbers;
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/event_buffer.json")).unwrap()
}
fn condition(spec: &Value, id: String) -> Condition {
    let kind = spec["kind"].as_str().unwrap();
    match kind {
        "false" => Condition::new(|_| Some(false)),
        "true" => Condition::new(|_| Some(true)),
        "missing" => Condition::new(|_| None),
        "throw" => Condition::try_new(|_| Err(Error::Condition("condition failed".into()))),
        "chat" => {
            let last = spec["last"].as_i64();
            Condition::chat(app_state::ChatCondition {
                id,
                message_range: last.map(|last| {
                    baileys_rs::proto::sync_action_value::SyncActionMessageRange {
                        last_message_timestamp: Some(last),
                        ..Default::default()
                    }
                }),
            })
        }
        _ => panic!(),
    }
}
#[test]
fn complete_event_streams_and_timers_match_original_buffer() {
    run_cases(&fixture());
}
/// Upstream master 3398k (eb9f471f): held edits stay their own
/// `messages.update` entries. Streams run through upstream's own
/// event-buffer.ts at b3c2d0c5 (scripts/generate-buffered-edit-fixtures.mjs).
#[test]
fn buffered_edits_stay_separate_updates_as_upstream() {
    run_cases(&serde_json::from_str(include_str!("fixtures/event_buffer_edits.json")).unwrap());
}
/// Upstream master #3640 and #3464: held history whose sync chunks all came
/// without `isLatest` goes out without it, and history of another request
/// first sends what is held. Streams run through upstream's own
/// event-buffer.ts at b3c2d0c5 (scripts/generate-buffered-history-fixtures.mjs).
#[test]
fn held_history_keeps_each_request_apart_as_upstream() {
    run_cases(&serde_json::from_str(include_str!("fixtures/event_buffer_history.json")).unwrap());
}
fn run_cases(fixture: &Value) {
    for (case_index, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
        let mut buffer = Buffer::new();
        let mut now = Duration::ZERO;
        for (step, (op, expected)) in case["operations"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["steps"].as_array().unwrap())
            .enumerate()
        {
            let mut result = None;
            let mut output = vec![];
            let work: Result<(), Error> = (|| {
                match op["op"].as_str().unwrap() {
                    "buffer" | "begin" => buffer.buffer(now),
                    "flush" => {
                        let (flushed, batches) = buffer.flush();
                        result = Some(flushed);
                        output = batches;
                    }
                    "destroy" => buffer.destroy(),
                    "end" => buffer.finish_function(now, op["success"].as_bool().unwrap()),
                    "tick" => {
                        now = Duration::from_millis(op["now"].as_u64().unwrap());
                        output = buffer.tick(now);
                    }
                    "emit" => {
                        if let Some(conditions) = op["conditions"].as_array() {
                            let updates = op["data"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .enumerate()
                                .map(|(i, data)| ChatUpdate {
                                    data: data.clone(),
                                    condition: conditions
                                        .get(i)
                                        .filter(|s| !s.is_null())
                                        .map(|c| condition(c, data["id"].as_str().unwrap().into())),
                                })
                                .collect();
                            output = buffer.emit_chat_updates(updates)?;
                        } else {
                            output =
                                buffer.emit(op["event"].as_str().unwrap(), op["data"].clone())?;
                        }
                    }
                    _ => panic!(),
                }
                Ok(())
            })();
            assert_eq!(
                work.is_err(),
                expected["error"].is_string(),
                "case{case_index} step{step} op{op}"
            );
            output.extend(buffer.take_failed_emissions());
            assert_eq!(
                buffer.is_buffering(),
                expected["buffering"].as_bool().unwrap(),
                "case{case_index} step{step}"
            );
            assert_eq!(
                result,
                expected["result"].as_bool(),
                "case{case_index} step{step}"
            );
            assert_eq!(
                numbers::canonical(&json!(output.iter().map(|b| &b.events).collect::<Vec<_>>())),
                numbers::canonical(&expected["emitted"]),
                "case{case_index} step{step} op{op}"
            );
        }
    }
}
#[test]
fn history_cache_clears_only_when_over_source_limit() {
    for case in fixture()["cacheCases"].as_array().unwrap() {
        let mut buffer = Buffer::new();
        let size = case["size"].as_u64().unwrap() as usize;
        let history = |chats: Value| json!({"chats":chats,"messages":[],"contacts":[]});
        buffer.buffer(Duration::ZERO);
        buffer
            .emit(
                "messaging-history.set",
                history(json!(
                    (0..size)
                        .map(|i| json!({"id":format!("chat{i}")}))
                        .collect::<Vec<_>>()
                )),
            )
            .unwrap();
        let (_, a) = buffer.flush();
        buffer.buffer(Duration::ZERO);
        buffer
            .emit("messaging-history.set", history(json!([{"id":"chat0"}])))
            .unwrap();
        let (_, b) = buffer.flush();
        assert_eq!(
            json!([
                a[0].events["messaging-history.set"]["chats"]
                    .as_array()
                    .unwrap()
                    .len(),
                b[0].events["messaging-history.set"]["chats"]
                    .as_array()
                    .unwrap()
                    .len()
            ]),
            case["counts"]
        );
    }
}
#[test]
fn native_condition_sidecars_and_error_boundaries_are_retained() {
    let mut buffer = Buffer::new();
    let updates = vec![ChatUpdate {
        data: json!({"id":"chat","archived":true}),
        condition: Some(Condition::new(|_| None)),
    }];
    let output = buffer.emit_chat_updates(updates).unwrap();
    assert_eq!(output[0].chat_conditions.len(), 1);
    assert!(output[0].chat_conditions[0].is_some());
    assert_eq!(
        output[0].chat_conditions[0]
            .as_ref()
            .unwrap()
            .evaluate(&Data::default())
            .unwrap(),
        None
    );
    buffer.buffer(Duration::ZERO);
    assert!(matches!(
        buffer.emit(
            "messages.upsert",
            json!({"type":"notify","messages":[{"key":null}]})
        ),
        Err(Error::Input(_))
    ));
    buffer.destroy();
    assert!(!buffer.is_buffering());
    assert!(buffer.data().message_upserts.is_empty());
    assert_eq!(buffer.next_deadline(), None);
}

/// Upstream master #3562 (with #3520's once-only unread guard): a copy of a
/// held message that only says it couldn't be decrypted doesn't replace the
/// readable (or revoked) one; a copy of another participant, a view-once or
/// "absent" marker, a partly read copy and a readable copy still do.
#[test]
fn a_failed_copy_of_a_held_message_keeps_the_readable_one() {
    const GROUP: &str = "120363000000000001@g.us";
    let key = json!({"id":"ONE","remoteJid":GROUP,"participant":"123456@lid","fromMe":false});
    let failed = json!({"key":key,"messageStubType":2,"messageStubParameters":["bad mac"]});
    let with = |base: &Value, extra: Value| {
        let mut out = base.clone();
        for (k, v) in extra.as_object().unwrap() {
            out[k] = v.clone();
        }
        out
    };
    // The message `ONE` once everything went out, and the chats' updates.
    let run = |history: bool, first: Value, steps: Vec<(&str, Value)>| {
        let mut buffer = Buffer::new();
        buffer.buffer(Duration::ZERO);
        let held = with(
            &json!({"key":key,"message":{"conversation":"first"},"messageTimestamp":100}),
            first,
        );
        if history {
            buffer
                .emit(
                    "messaging-history.set",
                    json!({"chats":[],"contacts":[],"messages":[held]}),
                )
                .unwrap();
        } else {
            buffer
                .emit(
                    "messages.upsert",
                    json!({"type":"append","messages":[held]}),
                )
                .unwrap();
        }
        for (event, payload) in steps {
            let payload = if event == "messages.upsert" {
                json!({"type":"append","messages":[payload]})
            } else {
                payload
            };
            buffer.emit(event, payload).unwrap();
        }
        let (_, batches) = buffer.flush();
        let mut found = vec![];
        let mut chats = vec![];
        for batch in batches {
            let events = serde_json::to_value(&batch.events).unwrap();
            for name in ["messages.upsert", "messaging-history.set"] {
                if let Some(messages) = events[name]["messages"].as_array() {
                    found.extend(messages.iter().filter(|m| m["key"]["id"] == "ONE").cloned());
                }
            }
            if let Some(updates) = events["chats.update"].as_array() {
                chats.extend(updates.iter().cloned());
            }
        }
        assert_eq!(found.len(), 1, "{found:?}");
        (found.remove(0), chats)
    };
    for history in [false, true] {
        let up = |m: Value| ("messages.upsert", m);
        for copy in [
            failed.clone(),
            with(
                &failed,
                json!({"message":{"senderKeyDistributionMessage":{"groupId":GROUP}}}),
            ),
            with(&failed, json!({"message":{"messageContextInfo":{}}})),
            with(&failed, json!({"message":{"statusLinkPreviewMetadata":{}}})),
            with(
                &failed,
                json!({"key":with(&key, json!({"participantAlt":"15550000001@s.whatsapp.net"}))}),
            ),
        ] {
            let (message, _) = run(history, json!({}), vec![up(copy.clone())]);
            assert_eq!(
                message["message"],
                json!({"conversation":"first"}),
                "{copy}"
            );
            assert!(
                message.get("messageStubType").is_none_or(Value::is_null),
                "{copy}"
            );
        }
        // A revoked held message is kept too.
        let (message, _) = run(
            history,
            json!({"message":null,"messageStubType":1}),
            vec![up(failed.clone())],
        );
        assert_eq!(message["messageStubType"], 1);
        // What gives way.
        for copy in [
            with(
                &failed,
                json!({"key":with(&key, json!({"participant":"987654@lid"}))}),
            ),
            with(
                &failed,
                json!({"key":with(&key, json!({"isViewOnce":true})),
                       "messageStubParameters":["Message absent from node","view_once"]}),
            ),
            with(
                &failed,
                json!({"messageStubParameters":["Message absent from node"]}),
            ),
            with(
                &failed,
                json!({"message":{"conversation":"opened group body"}}),
            ),
            with(&failed, json!({"message":{"messageHistoryNotice":{}}})),
        ] {
            let (message, _) = run(history, json!({}), vec![up(copy.clone())]);
            assert_eq!(message["messageStubType"], 2, "{copy}");
        }
        let (message, _) = run(
            history,
            json!({}),
            vec![
                up(failed.clone()),
                up(json!({"key":key,"message":{"conversation":"second"}})),
            ],
        );
        assert_eq!(message["message"], json!({"conversation":"second"}));
    }
    // The unread count goes down once for a read after a failed copy.
    let read = json!([{"key":key,"update":{"status":4}}]);
    let (_, chats) = run(
        false,
        json!({}),
        vec![
            ("chats.update", json!([{"id":GROUP,"unreadCount":1}])),
            ("messages.update", read.clone()),
            (
                "messages.upsert",
                json!({"key":with(&key, json!({"id":"TWO"})),"message":{"conversation":"second"}}),
            ),
            ("chats.update", json!([{"id":GROUP,"unreadCount":1}])),
            ("messages.upsert", failed.clone()),
            ("messages.update", read.clone()),
        ],
    );
    assert_eq!(chats.len(), 1, "{chats:?}");
    assert_eq!(chats[0]["unreadCount"].as_f64(), Some(1.0), "{chats:?}");
    // Read before: a failed copy then a read leaves a newer message's count.
    let (_, chats) = run(
        false,
        json!({"status":4}),
        vec![
            (
                "messages.upsert",
                json!({"key":with(&key, json!({"id":"TWO"})),"message":{"conversation":"second"}}),
            ),
            ("chats.update", json!([{"id":GROUP,"unreadCount":1}])),
            ("messages.upsert", failed.clone()),
            ("messages.update", read.clone()),
        ],
    );
    assert_eq!(chats[0]["unreadCount"].as_f64(), Some(1.0), "{chats:?}");
    // Two reads of one message lower the count once (#3520).
    let (_, chats) = run(
        false,
        json!({}),
        vec![
            ("chats.update", json!([{"id":GROUP,"unreadCount":2}])),
            ("messages.update", read.clone()),
            ("messages.update", read.clone()),
        ],
    );
    assert_eq!(chats[0]["unreadCount"].as_f64(), Some(1.0), "{chats:?}");
    // A view-once copy gives way whatever its error.
    let (message, _) = run(
        false,
        json!({}),
        vec![(
            "messages.upsert",
            with(
                &failed,
                json!({"key":with(&key, json!({"isViewOnce":true}))}),
            ),
        )],
    );
    assert_eq!(message["messageStubType"], 2);
}
/// Upstream master #3282: buffered history chunks hand on their LID-PN pairs
/// together, each pair once, a repeated one moved to the end; a buffer whose
/// chunks had none has no `lidPnMappings`.
#[test]
fn buffered_history_sets_keep_their_lid_pn_mappings() {
    let mut buffer = Buffer::new();
    let history = |pairs: Value| json!({"chats":[],"messages":[],"contacts":[],"lidPnMappings":pairs,"syncType":2,"progress":null});
    let pair =
        |n: u32| json!({"lid": format!("{n}@lid"), "pn": format!("{}@s.whatsapp.net", n + 100)});
    buffer.buffer(Duration::ZERO);
    buffer
        .emit("messaging-history.set", history(json!([pair(1), pair(2)])))
        .unwrap();
    buffer
        .emit("messaging-history.set", history(json!([])))
        .unwrap();
    buffer
        .emit("messaging-history.set", history(json!([pair(3), pair(1)])))
        .unwrap();
    let (_, flushed) = buffer.flush();
    assert_eq!(
        flushed[0].events["messaging-history.set"]["lidPnMappings"],
        json!([pair(2), pair(3), pair(1)])
    );
    buffer.buffer(Duration::ZERO);
    buffer
        .emit("messaging-history.set", history(json!([])))
        .unwrap();
    let (_, flushed) = buffer.flush();
    assert!(
        flushed[0].events["messaging-history.set"]
            .get("lidPnMappings")
            .is_none()
    );
}

/// Upstream master #3286: a recent-conversations snapshot (sync type 9) is
/// asked for to get the current state, so a chat from an earlier sync goes
/// out again, and a message is held back only while it waits in
/// `messages.upsert`.
#[test]
fn a_recent_conversations_snapshot_sends_known_chats_again() {
    let mut buffer = Buffer::new();
    let set = |sync_type: Option<u8>, chats: Value, messages: Value| {
        let mut set = json!({"chats": chats, "messages": messages, "contacts": []});
        if let Some(sync_type) = sync_type {
            set["syncType"] = json!(sync_type);
        }
        set
    };
    let key = |id: &str| json!({"remoteJid": "1@s.whatsapp.net", "fromMe": false, "id": id});
    buffer.buffer(Duration::ZERO);
    buffer
        .emit(
            "messaging-history.set",
            set(Some(2), json!([{"id": "chat"}]), json!([{"key": key("A")}])),
        )
        .unwrap();
    buffer.flush();
    for (sync_type, chats, messages) in [(Some(2), 0, 0), (Some(9), 1, 1)] {
        buffer.buffer(Duration::ZERO);
        buffer
            .emit(
                "messaging-history.set",
                set(
                    sync_type,
                    json!([{"id": "chat"}]),
                    json!([{"key": key("A")}]),
                ),
            )
            .unwrap();
        let (_, out) = buffer.flush();
        let history = &out[0].events["messaging-history.set"];
        assert_eq!(
            history["chats"].as_array().unwrap().len(),
            chats,
            "{sync_type:?}"
        );
        assert_eq!(
            history["messages"].as_array().unwrap().len(),
            messages,
            "{sync_type:?}"
        );
    }
    // a message waiting in messages.upsert is not sent twice
    buffer.buffer(Duration::ZERO);
    buffer
        .emit(
            "messages.upsert",
            json!({"messages": [{"key": key("B"), "messageTimestamp": 1}], "type": "notify"}),
        )
        .unwrap();
    buffer
        .emit(
            "messaging-history.set",
            set(
                Some(9),
                json!([]),
                json!([{"key": key("B")}, {"key": key("C")}]),
            ),
        )
        .unwrap();
    let (_, out) = buffer.flush();
    let ids: Vec<_> = out[0].events["messaging-history.set"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["key"]["id"].clone())
        .collect();
    assert_eq!(ids, [json!("C")]);
}

/// Upstream master #3273 (scripts/probe-history-contacts.mjs at 11fdcd7b): a
/// history contact seen before goes out again when it brings a username, LID
/// or phone number, not only a name.
#[test]
fn a_history_contact_seen_before_goes_out_again_with_a_username_lid_or_number() {
    let mut buffer = Buffer::new();
    let mut seen = vec![];
    for contacts in [
        json!([{"id":"1@s.whatsapp.net","name":"A"}]),
        json!([{"id":"1@s.whatsapp.net","username":"u"}]),
        json!([{"id":"1@s.whatsapp.net"}]),
        json!([{"id":"1@s.whatsapp.net","lid":"9@lid"}]),
        json!([{"id":"1@s.whatsapp.net","phoneNumber":"1@s.whatsapp.net","name":null}]),
    ] {
        buffer.buffer(std::time::Duration::ZERO);
        buffer
            .emit(
                "messaging-history.set",
                json!({"chats":[],"contacts":contacts,"messages":[],"syncType":2,"progress":null,"isLatest":false}),
            )
            .unwrap();
        for batch in buffer.flush().1 {
            if let Some(set) = batch.events.get("messaging-history.set") {
                seen.push(set["contacts"].clone());
            }
        }
    }
    assert_eq!(
        json!(seen),
        json!([[{"id":"1@s.whatsapp.net","name":"A"}],[{"id":"1@s.whatsapp.net","username":"u"}],[],[{"id":"1@s.whatsapp.net","lid":"9@lid"}],[{"id":"1@s.whatsapp.net","phoneNumber":"1@s.whatsapp.net","name":null}]])
    );
}

/// Upstream master 3398k: while buffering, an edit of a buffered message
/// stays its own `messages.update`, with its `editTimestampMs` (3398j), and
/// the buffered upsert keeps the original content.
#[test]
fn a_buffered_edit_stays_apart_from_its_buffered_message() {
    let mut buffer = Buffer::new();
    let key = json!({"remoteJid":"200@s.whatsapp.net","fromMe":false,"id":"M1"});
    buffer.buffer(Duration::ZERO);
    buffer
        .emit(
            "messages.upsert",
            json!({"messages":[{"key":key,"message":{"conversation":"first"},"messageTimestamp":1}],"type":"notify"}),
        )
        .unwrap();
    buffer
        .emit(
            "messages.update",
            json!([{"key":key,"update":{"message":{"editedMessage":{"message":{"conversation":"second"}}},"messageTimestamp":2,"editTimestampMs":2000}}]),
        )
        .unwrap();
    let (_, flushed) = buffer.flush();
    assert_eq!(flushed.len(), 1);
    let events = &flushed[0].events;
    let message = &events["messages.upsert"]["messages"][0];
    assert_eq!(message["message"]["conversation"], "first");
    assert_eq!(message["messageTimestamp"], 1);
    assert!(message.get("editTimestampMs").is_none(), "{message:?}");
    let update = &events["messages.update"][0];
    assert_eq!(update["key"], key);
    assert_eq!(update["update"]["editTimestampMs"], 2000);
}
