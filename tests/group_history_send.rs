//! The sending half of group history (roadmap track 12) against upstream
//! 7.3.1's own functions (scripts/generate-group-history-send-fixtures.mjs):
//! what is shareable, which messages and pins are picked, poll add-option
//! lists, the bundled `WebMessageInfo`, the `GroupHistory` bytes and the
//! reporting tokens, all compared as wire bytes. `prepare`, the steps of
//! `sendGroupHistory` between the receivers and the upload, is tested by
//! hand below and on the socket (tests/socket_group_history_send.rs).
use baileys_rs::{
    binary::NodeContent,
    group_history::{self as gh, StoredMessage},
    messages::status::{StatusInfo, StatusKind},
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/group_history_send.json")).unwrap()
}
fn unhex(v: &Value) -> Vec<u8> {
    let s = v.as_str().unwrap();
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
/// A fixture message: its wire bytes, `statusKind`, `isGroupStatus`, and
/// the `pollAddOption` that baileys-rs keeps as Message field 121.
fn stored(v: &Value) -> StoredMessage {
    let mut info = proto::WebMessageInfo::decode(unhex(&v["wire"]).as_slice()).unwrap();
    if let Some(add) = v.get("pollAddOption") {
        let add = proto::message::PollAddOptionMessage::decode(unhex(add).as_slice()).unwrap();
        info.message
            .get_or_insert_with(Default::default)
            .poll_add_option_message = Some(Box::new(add));
    }
    let status_kind = v["statusKind"].as_str().map(|k| match k {
        "personal" => StatusKind::Personal,
        "group" => StatusKind::Group,
        "channel" => StatusKind::Channel,
        other => panic!("status kind {other}"),
    });
    StoredMessage {
        info,
        status: StatusInfo {
            status_kind,
            is_group_status: v["isGroupStatus"] == json!(true),
        },
    }
}
fn all(v: &Value) -> Vec<StoredMessage> {
    v.as_array().unwrap().iter().map(stored).collect()
}
fn indices(input: &[StoredMessage], output: &[&StoredMessage]) -> Vec<usize> {
    output
        .iter()
        .map(|o| input.iter().position(|i| std::ptr::eq(i, *o)).unwrap())
        .collect()
}

#[test]
fn shareable_messages_match_upstream() {
    let f = fixture();
    for case in f["shareable"].as_array().unwrap() {
        assert_eq!(
            gh::is_shareable(&stored(&case["message"])),
            case["expected"].as_bool().unwrap(),
            "{}",
            case["label"]
        );
    }
}

#[test]
fn selected_messages_match_upstream() {
    let f = fixture();
    let group = f["group"].as_str().unwrap();
    let now = f["now"].as_u64().unwrap();
    for case in f["select"].as_array().unwrap() {
        let messages = all(&case["messages"]);
        let options = &case["options"];
        let selected = gh::select_messages(
            group,
            &messages,
            now,
            options["limit"].as_u64().map(|l| l as usize),
            options["timeLimitSeconds"]
                .as_f64()
                .unwrap_or(gh::TIME_LIMIT_SECONDS as f64),
        );
        assert_eq!(
            json!(indices(&messages, &selected)),
            case["expected"],
            "{}",
            case["label"]
        );
    }
}

#[test]
fn out_of_window_pins_match_upstream() {
    let f = fixture();
    let group = f["group"].as_str().unwrap();
    let now = f["now"].as_u64().unwrap();
    for case in f["pins"].as_array().unwrap() {
        let pinned = all(&case["pinned"]);
        let in_window = all(&case["inWindow"]);
        let in_window: Vec<&StoredMessage> = in_window.iter().collect();
        let options = &case["options"];
        let picked = gh::select_out_of_window_pins(
            group,
            &pinned,
            &in_window,
            now,
            options["timeLimitSeconds"]
                .as_f64()
                .unwrap_or(gh::TIME_LIMIT_SECONDS as f64),
            options["limit"]
                .as_u64()
                .map_or(gh::PIN_LIMIT, |l| l as usize),
        );
        assert_eq!(
            json!(indices(&pinned, &picked)),
            case["expected"],
            "{}",
            case["label"]
        );
    }
}

#[test]
fn poll_add_option_lists_match_upstream() {
    let f = fixture();
    for case in f["lists"].as_array().unwrap() {
        let shared = all(&case["shared"]);
        let shared: Vec<&StoredMessage> = shared.iter().collect();
        let options = all(&case["options"]);
        let lists = gh::poll_add_option_lists(&shared, &options, case["now"].as_u64().unwrap());
        assert_eq!(lists.len() as u64, case["count"].as_u64().unwrap());
        let encoded = gh::encode(&gh::GroupHistory {
            lists,
            ..Default::default()
        });
        assert_eq!(
            hex(&encoded),
            case["expected"].as_str().unwrap(),
            "{}",
            case["label"]
        );
    }
}

#[test]
fn bundled_message_infos_match_upstream() {
    let f = fixture();
    for case in f["infos"].as_array().unwrap() {
        let info = gh::to_web_message_info(&stored(&case["message"]));
        let encoded = gh::encode(&gh::GroupHistory {
            messages: vec![info],
            ..Default::default()
        });
        assert_eq!(
            hex(&encoded),
            case["expected"].as_str().unwrap(),
            "{}",
            case["label"]
        );
    }
}

fn history(case: &Value) -> gh::GroupHistory {
    let infos = |v: &Value| -> Vec<proto::WebMessageInfo> {
        all(v).iter().map(gh::to_web_message_info).collect()
    };
    gh::GroupHistory {
        messages: infos(&case["messages"]),
        lists: case["lists"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| gh::AssociatedList {
                // As the generator: a list entry keeps its poll option.
                messages: all(&l["messages"])
                    .iter()
                    .map(|m| {
                        let mut info = gh::to_web_message_info(m);
                        if let Some(message) = info.message.as_mut() {
                            message.poll_add_option_message = m
                                .info
                                .message
                                .as_ref()
                                .and_then(|m| m.poll_add_option_message.clone());
                        }
                        info
                    })
                    .collect(),
                parent: l["parent"]
                    .as_str()
                    .map(|_| proto::MessageKey::decode(unhex(&l["parent"]).as_slice()).unwrap()),
                association_type: l["associationType"].as_u64(),
            })
            .collect(),
        comments: infos(&case["comments"]),
        pins: infos(&case["pins"]),
        theme: (!case["theme"].is_null()).then(|| gh::to_web_message_info(&stored(&case["theme"]))),
    }
}

#[test]
fn encoded_bundles_match_upstream_and_inflate_back() {
    let f = fixture();
    for case in f["encode"].as_array().unwrap() {
        let history = history(case);
        let encoded = gh::encode(&history);
        assert_eq!(
            hex(&encoded),
            case["expected"].as_str().unwrap(),
            "{}",
            case["label"]
        );
        // flate2's bytes are not Node's, but they are zlib and inflate back.
        let compressed = gh::compress(&encoded);
        assert_eq!(compressed[0], 0x78);
        assert_eq!(
            gh::decompress(&compressed, gh::MAX_INFLATED_BYTES).unwrap(),
            encoded
        );
        // The receiving half reads what the sending half wrote.
        let decoded = gh::decode(&encoded).unwrap();
        assert_eq!(decoded.messages, history.messages, "{}", case["label"]);
        assert_eq!(decoded.comments, history.comments);
        assert_eq!(decoded.pins, history.pins);
        assert_eq!(decoded.theme, history.theme);
        assert_eq!(decoded.lists, history.lists);
    }
}

#[test]
fn reporting_tokens_match_upstream() {
    let f = fixture();
    for case in f["tokens"].as_array().unwrap() {
        let encoded = f["encode"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["label"] == case["encoded"])
            .unwrap();
        let tokens = gh::reporting_tokens(
            &unhex(&encoded["expected"]),
            &unhex(&case["secret"]),
            case["sender"].as_str().unwrap(),
            case["group"].as_str().unwrap(),
        )
        .unwrap();
        let got: Vec<Value> = tokens
            .iter()
            .map(|t| {
                json!({
                    "stanzaId": t.stanza_id,
                    "token": t.token.as_deref().map(hex),
                    "version": t.version,
                })
            })
            .collect();
        assert_eq!(json!(got), case["expected"], "{}", case["label"]);
        let shape = |n: &baileys_rs::binary::BinaryNode| -> Value {
            fn shape(n: &baileys_rs::binary::BinaryNode) -> Value {
                json!({
                    "tag": n.tag,
                    "attrs": n.attrs,
                    "content": match &n.content {
                        Some(NodeContent::Children(c)) => json!(c.iter().map(shape).collect::<Vec<_>>()),
                        Some(NodeContent::Bytes(b)) => json!(hex(b)),
                        _ => Value::Null,
                    },
                })
            }
            shape(n)
        };
        assert_eq!(
            gh::reporting_node(&tokens).as_ref().map(shape),
            if case["node"].is_null() {
                None
            } else {
                Some(case["node"].clone())
            },
            "{}",
            case["label"]
        );
    }
}

// ---- `prepare`, by hand: the steps of upstream's sendGroupHistory that
// need no socket, with its checks, statuses and messages.

const G: &str = "120363000000000000@g.us";
const NOW: u64 = 1_800_000_000;
const DAY: u64 = 86_400;
fn text(id: &str, t: u64, participant: &str) -> StoredMessage {
    proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some(G.into()),
            from_me: Some(false),
            id: Some(id.into()),
            participant: Some(participant.into()),
        }),
        message: Some(proto::Message {
            conversation: Some(format!("msg {id}")),
            ..Default::default()
        }),
        message_timestamp: Some(t),
        ..Default::default()
    }
    .into()
}
fn comment(id: &str, parent: proto::MessageKey) -> StoredMessage {
    let mut m = text(id, NOW - 200, "93333@lid");
    m.info.comment_metadata = Some(proto::CommentMetadata {
        comment_parent_key: Some(parent),
        ..Default::default()
    });
    m
}
fn id_key(id: &str) -> proto::MessageKey {
    proto::MessageKey {
        id: Some(id.into()),
        ..Default::default()
    }
}
fn error(result: Result<gh::Prepared, gh::Error>) -> (Option<u16>, String) {
    let e = result.unwrap_err();
    (e.status(), e.to_string())
}
fn ids(infos: &[proto::WebMessageInfo]) -> Vec<&str> {
    infos
        .iter()
        .map(|m| m.key.as_ref().unwrap().id.as_deref().unwrap())
        .collect()
}

#[test]
fn prepare_picks_upstreams_records() {
    let history = [text("OLD1", NOW - 600, "93333@lid"), {
        let mut m = text("OLD2", NOW - 300, "");
        m.info.key.as_mut().unwrap().from_me = Some(true);
        m.info.key.as_mut().unwrap().participant = None;
        m
    }];
    let pinned = [text("PINNED", NOW - 60 * DAY, "93333@lid")];
    let comments = [
        comment("COMMENT", id_key("OLD1")),
        comment("ORPHAN", id_key("NOT_SHARED")),
        comment(
            "ON_PIN",
            proto::MessageKey {
                id: Some("PINNED".into()),
                from_me: Some(false),
                participant: Some("93333@lid".into()),
                ..Default::default()
            },
        ),
        comment(
            "WRONG",
            proto::MessageKey {
                id: Some("OLD1".into()),
                from_me: Some(false),
                participant: Some("99999@lid".into()),
                ..Default::default()
            },
        ),
        comment(
            "MINE",
            proto::MessageKey {
                id: Some("OLD2".into()),
                from_me: Some(true),
                ..Default::default()
            },
        ),
        {
            let mut m = comment("EXPIRED", id_key("OLD1"));
            m.info.message_timestamp = Some(NOW - 2 * DAY);
            m.info.ephemeral_duration = Some(DAY as u32);
            m
        },
        {
            let mut m = comment("ELSEWHERE", id_key("OLD1"));
            m.info.key.as_mut().unwrap().remote_jid = Some("999@g.us".into());
            m
        },
    ];
    let mut theme = text("THEME", NOW - 900, "");
    theme.info.message = None;
    let selection = gh::Selection {
        pinned_messages: &pinned,
        comment_messages: &comments,
        theme_message: Some(&theme),
        ..Default::default()
    };
    let prepared = gh::prepare(G, &history, &selection, NOW).unwrap();
    assert_eq!(
        prepared
            .selected
            .iter()
            .map(|m| m.info.key.as_ref().unwrap().id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["OLD2", "OLD1"]
    );
    let decoded = gh::decode(&prepared.encoded).unwrap();
    assert_eq!(ids(&decoded.messages), ["OLD2", "OLD1"]);
    assert_eq!(ids(&decoded.pins), ["PINNED"]);
    assert_eq!(ids(&decoded.comments), ["COMMENT", "ON_PIN", "MINE"]);
    assert_eq!(
        ids(std::slice::from_ref(decoded.theme.as_ref().unwrap())),
        ["THEME"]
    );
    assert_eq!(
        gh::decompress(&prepared.compressed, gh::MAX_INFLATED_BYTES).unwrap(),
        prepared.encoded
    );
    // Every record for the expiry check before the upload.
    assert_eq!(prepared.records.len(), 2 + 1 + 3 + 1);
    // A theme from another chat, or expired, is left out.
    let mut elsewhere = theme.clone();
    elsewhere.info.key.as_mut().unwrap().remote_jid = Some("999@g.us".into());
    for theme in [elsewhere, {
        let mut m = theme.clone();
        m.info.message_timestamp = Some(NOW - 2 * DAY);
        m.info.ephemeral_duration = Some(DAY as u32);
        m
    }] {
        let selection = gh::Selection {
            theme_message: Some(&theme),
            ..Default::default()
        };
        let decoded =
            gh::decode(&gh::prepare(G, &history, &selection, NOW).unwrap().encoded).unwrap();
        assert_eq!(decoded.theme, None);
    }
}

#[test]
fn prepare_keeps_only_comments_whose_parent_is_bundled() {
    // Two bundled messages share an ID: an ID-only parent is ambiguous.
    let history = [
        text("SAME", NOW - 600, "93333@lid"),
        text("SAME", NOW - 500, "94444@lid"),
        {
            // An author named only at the top level.
            let mut m = text("TOP", NOW - 400, "");
            m.info.key.as_mut().unwrap().participant = None;
            m.info.participant = Some("95555@lid".into());
            m
        },
    ];
    let parent = |id: &str, participant: &str| proto::MessageKey {
        id: Some(id.into()),
        from_me: Some(false),
        participant: Some(participant.into()),
        ..Default::default()
    };
    let comments = [
        comment("AMBIGUOUS", id_key("SAME")),
        comment("BY_AUTHOR", parent("SAME", "94444@lid")),
        comment("BY_DEVICE", parent("SAME", "93333:2@lid")),
        // The key has no participant, so no named author matches it, not
        // even one that does not decode.
        comment("NOT_A_JID", parent("TOP", "not a jid")),
        comment("TOP_AUTHOR", parent("TOP", "95555@lid")),
        comment("TOP_ID", id_key("TOP")),
    ];
    let selection = gh::Selection {
        comment_messages: &comments,
        ..Default::default()
    };
    let decoded = gh::decode(&gh::prepare(G, &history, &selection, NOW).unwrap().encoded).unwrap();
    assert_eq!(ids(&decoded.comments), ["BY_AUTHOR", "BY_DEVICE", "TOP_ID"]);
}

#[test]
fn prepare_caps_the_window_at_30_days() {
    let history = [
        text("OLD1", NOW - 600, "93333@lid"),
        text("OLD31", NOW - 31 * DAY, "93333@lid"),
    ];
    let pinned = [text("PINNED", NOW - 60 * DAY, "93333@lid")];
    let selection = gh::Selection {
        time_limit_seconds: Some((60 * DAY) as f64),
        pinned_messages: &pinned,
        ..Default::default()
    };
    let prepared = gh::prepare(G, &history, &selection, NOW).unwrap();
    assert_eq!(prepared.selected.len(), 1);
    // The pin is out of the capped window, so it goes in as a pin.
    assert_eq!(
        ids(&gh::decode(&prepared.encoded).unwrap().pins),
        ["PINNED"]
    );
    // A shorter window shares less.
    let selection = gh::Selection {
        time_limit_seconds: Some(500.0),
        ..Default::default()
    };
    assert_eq!(
        error(gh::prepare(G, &history, &selection, NOW)),
        (
            Some(400),
            "none of the messages can be shared as group history".into()
        )
    );
}

#[test]
fn prepare_refuses_what_upstream_refuses() {
    let history = [text("OLD1", NOW - 600, "93333@lid")];
    for limit in [f64::NAN, 0.0, -1.0, f64::INFINITY] {
        let selection = gh::Selection {
            time_limit_seconds: Some(limit),
            ..Default::default()
        };
        assert_eq!(
            error(gh::prepare(G, &history, &selection, NOW)),
            (
                Some(400),
                "timeLimitSeconds must be a positive number".into()
            ),
            "{limit}"
        );
    }
    // A tiny positive window is allowed.
    let selection = gh::Selection {
        time_limit_seconds: Some(f64::MIN_POSITIVE),
        ..Default::default()
    };
    assert_eq!(
        error(gh::prepare(G, &history, &selection, NOW)).0,
        Some(400)
    );
    let old = [text("OLD", NOW - 40 * DAY, "93333@lid")];
    assert_eq!(
        error(gh::prepare(G, &old, &Default::default(), NOW)),
        (
            Some(400),
            "none of the messages can be shared as group history".into()
        )
    );
    // Limit zero shares nothing.
    let selection = gh::Selection {
        limit: Some(0),
        ..Default::default()
    };
    assert_eq!(
        error(gh::prepare(G, &history, &selection, NOW)).0,
        Some(400)
    );
}

#[test]
fn prepare_counts_records_as_receivers_do() {
    let history = [text("OLD1", NOW - 600, "93333@lid")];
    let comments = |n: usize| -> Vec<StoredMessage> {
        (0..n)
            .map(|i| {
                let mut m = comment(&format!("C{i}"), id_key("OLD1"));
                m.info.message = None;
                m
            })
            .collect()
    };
    // One message and 4999 comments: 5000 records.
    let at_limit = comments(gh::MAX_RECORDS - 1);
    let selection = gh::Selection {
        comment_messages: &at_limit,
        ..Default::default()
    };
    let prepared = gh::prepare(G, &history, &selection, NOW).unwrap();
    assert_eq!(prepared.records.len(), gh::MAX_RECORDS);
    let over = comments(gh::MAX_RECORDS);
    let selection = gh::Selection {
        comment_messages: &over,
        ..Default::default()
    };
    assert_eq!(
        error(gh::prepare(G, &history, &selection, NOW)),
        (
            Some(413),
            "group history bundle has too many records".into()
        )
    );
    // A poll add-option list counts once, and each option once.
    let mut poll = text("POLL", NOW - 100, "93333@lid");
    poll.info.message = Some(proto::Message {
        poll_creation_message: Some(Box::default()),
        ..Default::default()
    });
    let option = |i: usize| -> StoredMessage {
        let mut m = text(&format!("O{i}"), NOW - 50, "93333@lid");
        m.info.message = Some(proto::Message {
            message_context_info: Some(proto::MessageContextInfo {
                message_association: Some(proto::MessageAssociation {
                    association_type: Some(20),
                    parent_message_key: Some(id_key("POLL")),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            poll_add_option_message: Some(Box::default()),
            ..Default::default()
        });
        m
    };
    let history = [poll];
    // 1 poll + 1 list + 4997 options + 1 comment = 5000.
    let options: Vec<_> = (0..gh::MAX_RECORDS - 3).map(option).collect();
    let one = comments(1);
    let selection = gh::Selection {
        poll_add_option_messages: &options,
        comment_messages: &one,
        ..Default::default()
    };
    let mut one_poll = one.clone();
    one_poll[0].info.comment_metadata = Some(proto::CommentMetadata {
        comment_parent_key: Some(id_key("POLL")),
        ..Default::default()
    });
    let selection = gh::Selection {
        comment_messages: &one_poll,
        ..selection
    };
    let prepared = gh::prepare(G, &history, &selection, NOW).unwrap();
    assert_eq!(prepared.records.len(), gh::MAX_RECORDS - 1);
    let two = [one_poll[0].clone(), {
        let mut m = one_poll[0].clone();
        m.info.key.as_mut().unwrap().id = Some("C1".into());
        m
    }];
    let selection = gh::Selection {
        comment_messages: &two,
        ..selection
    };
    assert_eq!(
        error(gh::prepare(G, &history, &selection, NOW)).0,
        Some(413)
    );
}

#[test]
fn stored_messages_read_upstream_json() {
    let value = json!({
        "key": {"remoteJid": G, "fromMe": false, "id": "OPT", "participant": "777@lid"},
        "messageTimestamp": 1_800_000_000u64,
        "message": {"messageContextInfo": {"messageAssociation": {
            "associationType": 20,
            "parentMessageKey": {"remoteJid": G, "fromMe": true, "id": "POLL"}
        }}},
        "pollAddOption": {
            "pollCreationMessageKey": {"remoteJid": G, "fromMe": true, "id": "POLL"},
            "addOption": {"optionName": "Friday"}
        },
        "statusKind": "group",
        "isGroupStatus": true,
        "userReceipt": [{"userJid": "2@lid", "readTimestamp": 5}]
    });
    let m = StoredMessage::from_value(&value).unwrap();
    assert_eq!(m.status.status_kind, Some(StatusKind::Group));
    assert!(m.status.is_group_status);
    let add = m
        .info
        .message
        .as_ref()
        .unwrap()
        .poll_add_option_message
        .as_ref()
        .unwrap();
    assert_eq!(
        add.add_option.as_ref().unwrap().option_name.as_deref(),
        Some("Friday")
    );
    assert_eq!(m.info.user_receipt.len(), 1);
    // isGroupStatus only counts when it is `true`, as upstream's check.
    for flag in [json!("yes"), json!(1), json!(false), Value::Null] {
        let m =
            StoredMessage::from_value(&json!({"key": {"id": "A"}, "isGroupStatus": flag})).unwrap();
        assert!(!m.status.is_group_status);
        assert_eq!(m.status.status_kind, None);
    }
    // A message without a pollAddOption keeps its message as it is.
    let m = StoredMessage::from_value(&json!({"key": {"id": "A"}})).unwrap();
    assert_eq!(m.info.message, None);
}

/// What the connector publishes in `messages.upsert` reads back: a received
/// message's plain JSON (numbers, `{type: "Buffer"}` bytes) and our own
/// protobufjs JSON (enum names, string longs, base64), with the key's extra
/// fields.
#[test]
fn published_messages_read_back() {
    use baileys_rs::proto_json::{self, JsonField};
    let info = proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some(G.into()),
            from_me: Some(false),
            id: Some("3EB0AAA".into()),
            participant: Some("93333@lid".into()),
        }),
        message: Some(proto::Message {
            extended_text_message: Some(Box::new(proto::message::ExtendedTextMessage {
                text: Some("hi".into()),
                context_info: Some(Box::new(proto::ContextInfo {
                    expiration: Some(86_400),
                    ..Default::default()
                })),
                ..Default::default()
            })),
            message_context_info: Some(proto::MessageContextInfo {
                message_secret: Some(vec![9; 32]),
                ..Default::default()
            }),
            ..Default::default()
        }),
        message_timestamp: Some(NOW),
        status: Some(proto::web_message_info::Status::ServerAck as i32),
        push_name: Some("Old".into()),
        ephemeral_duration: Some(86_400),
        ..Default::default()
    };
    for mut value in [
        proto_json::plain(|| info.to_value()),
        proto_json::protobuf(|| info.to_value()),
    ] {
        value["key"]["participantAlt"] = json!("33333@s.whatsapp.net");
        value["key"]["addressingMode"] = json!("lid");
        value["statusKind"] = Value::Null;
        let m = StoredMessage::from_value(&value).unwrap();
        assert_eq!(m.info, info, "{value}");
        assert!(gh::is_shareable(&m));
        assert_eq!(gh::select_messages(G, &[m], NOW, None, 3600.0).len(), 1);
    }
}
