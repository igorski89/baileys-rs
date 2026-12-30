use baileys_rs::{
    binary::{BinaryNode, NodeContent},
    messages::{
        self,
        incoming::{self, Plan},
        own,
    },
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/incoming_messages.json")).unwrap()
}
fn hex(v: &Value) -> Vec<u8> {
    v.as_str()
        .unwrap()
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
fn wire(v: Vec<u8>) -> String {
    v.iter().map(|b| format!("{b:02x}")).collect()
}
fn node(v: &Value) -> BinaryNode {
    let mut n = BinaryNode::new(v["tag"].as_str().unwrap());
    for (k, v) in v["attrs"].as_object().unwrap() {
        n = n.attr(k, v.as_str().unwrap());
    }
    if let Some(c) = v["content"].as_array() {
        n = n.with_content(NodeContent::Children(c.iter().map(node).collect()));
    }
    n
}
#[test]
fn cleaned_keys_classifiers_and_common_receive_effects_match_original() {
    for case in fixture()["cleanup"].as_array().unwrap() {
        let mut message = proto::WebMessageInfo::decode(hex(&case["input"]).as_slice()).unwrap();
        incoming::clean(&mut message, "100:7@s.whatsapp.net", "1000:7@lid").unwrap();
        assert_eq!(message.encode_to_vec(), hex(&case["output"]), "{case}");
        assert_eq!(incoming::is_real(&message), case["real"].as_bool().unwrap());
        assert_eq!(
            incoming::increments_unread(&message),
            case["unread"].as_bool().unwrap()
        );
        let chat = incoming::chat_id(message.key.as_ref().unwrap());
        if case.get("error").is_some() {
            assert!(chat.is_err());
            continue;
        }
        assert_eq!(chat.unwrap(), case["chat"].as_str().unwrap());
        let effects = own::effects_received(&message, true).unwrap();
        let mut events = vec![];
        if let Some(mutation) = effects.mutation {
            let update = match mutation {
                own::Mutation::Revoke {
                    key, original_key, ..
                } => {
                    json!({"key":wire(key.encode_to_vec()),"revoke":true,"originalKey":wire(original_key.encode_to_vec())})
                }
                own::Mutation::Edit {
                    key,
                    message,
                    timestamp,
                    ..
                } => {
                    json!({"key":wire(key.encode_to_vec()),"message":wire(message.encode_to_vec()),"timestamp":timestamp as i64})
                }
            };
            events.push(json!({"name":"messages.update","data":[update]}));
        }
        if let Some(r) = effects.reaction {
            events.push(json!({"name":"messages.reaction","data":[{"key":r.key.map(|k|wire(k.encode_to_vec())),"reaction":wire(r.reaction.encode_to_vec())}]}));
        }
        if let Some(chat) = effects.chat {
            let mut value = json!({"id":chat.id});
            if let Some(m) = chat.messages {
                value["messages"] = json!(
                    m.iter()
                        .map(|m| wire(m.encode_to_vec()))
                        .collect::<Vec<_>>()
                );
            }
            if let Some(t) = chat.conversation_timestamp {
                value["conversationTimestamp"] = json!(t as i64);
            }
            if let Some(c) = chat.unread_count {
                value["unreadCount"] = json!(c);
            }
            if let Some(v) = chat.archived {
                value["archived"] = json!(v);
            }
            if let Some(v) = chat.read_only {
                value["readOnly"] = json!(v);
            }
            if let Some(v) = chat.ephemeral_setting_timestamp {
                value["ephemeralSettingTimestamp"] = json!(v as i64);
            }
            if let Some(v) = chat.ephemeral_expiration {
                value["ephemeralExpiration"] = json!(v);
            }
            if let Some(mode) = chat.disappearing_mode {
                use baileys_rs::proto_json::{self, JsonField};
                value["disappearingMode"] =
                    proto_json::with_upstream_json(|| proto_json::protobuf(|| mode.to_value()));
            }
            events.push(json!({"name":"chats.update","data":[value]}));
        }
        assert_eq!(json!(events), case["events"], "{case}");
    }
}
#[test]
fn incoming_receive_decisions_and_cleaned_upserts_match_original_handler() {
    for case in fixture()["policies"].as_array().unwrap() {
        let message = proto::WebMessageInfo::decode(hex(&case["input"]).as_slice()).unwrap();
        let mut envelope = messages::Envelope {
            message,
            key_metadata: messages::KeyMetadata {
                remote_jid_alt: case["alt"].as_str().map(str::to_owned),
                ..Default::default()
            },
            category: case["category"].as_str().map(str::to_owned),
            retry_count: None,
            author: case["author"].as_str().unwrap().into(),
            sender: String::new(),
            protobuf: false,
            status: Default::default(),
        };
        let node = node(&case["node"]);
        let action = incoming::plan(
            &envelope,
            &node,
            case["active"].as_bool().unwrap(),
            1700000100,
        );
        let mut expected = vec![];
        match action {
            Plan::Drop { nack } => {
                assert_eq!(case["trace"], json!([{"kind":"ack","nack":nack}]), "{case}");
                continue;
            }
            // The socket names the reason in the stub before upserting it.
            Plan::SenderDrop(reason) => {
                expected.push(json!({"kind":"ack","nack":null}));
                envelope.message.message_stub_parameters =
                    vec![incoming::NO_MESSAGE.into(), reason.into()];
            }
            // 7.0.2's trace: since 7.2.2 the ack follows only when no receipt went out.
            Plan::Retry => {
                expected.push(json!({"kind":"retry"}));
                expected.push(json!({"kind":"ack","nack":500}));
            }
            Plan::Placeholder => {
                expected.push(json!({"kind":"placeholder"}));
                expected.push(json!({"kind":"ack","nack":null}));
            }
            Plan::Newsletter => expected.push(json!({"kind":"ack","nack":null})),
            Plan::Withheld { .. } => unreachable!("chosen by withheld_plan, not plan_statuses"),
            Plan::Stub => expected.push(json!({"kind":"ack","nack":null})),
            Plan::Delivery {
                kind,
                participant,
                history,
            } => {
                let key = envelope.message.key.as_ref().unwrap();
                expected.push(json!({"kind":"receipt","jid":key.remote_jid,"participant":participant,"ids":[key.id],"type":kind.map(|t|t.as_str())}));
                if history {
                    expected.push(json!({"kind":"receipt","jid":key.remote_jid,"participant":null,"ids":[key.id],"type":"hist_sync"}));
                }
            }
        }
        incoming::clean(&mut envelope.message, "100:7@s.whatsapp.net", "1000:7@lid").unwrap();
        expected.push(json!({"kind":"upsert","type":if node.attrs["offline"].is_empty(){"notify"}else{"append"},"wire":wire(envelope.message.encode_to_vec())}));
        assert_eq!(json!(expected), case["trace"], "{case}");
    }
}

/// Upstream 7.2.3 (#3142): a retry asks the phone only the first time, not for
/// messages it can't send, and not for messages over 14 days old.
#[test]
fn only_the_first_retry_of_a_recent_sendable_message_asks_the_phone() {
    use baileys_rs::binary::BinaryNode;
    let now = 1_700_000_000;
    let plain = BinaryNode::new("message");
    let unavailable = |attrs: &[(&str, &str)]| {
        let mut child = BinaryNode::new("unavailable");
        for (name, value) in attrs {
            child = child.attr(*name, *value);
        }
        BinaryNode::new("message")
            .with_content(baileys_rs::binary::NodeContent::Children(vec![child]))
    };
    assert!(incoming::retry_asks_phone(1, &plain, now - 60, now));
    assert!(!incoming::retry_asks_phone(2, &plain, now - 60, now));
    assert!(!incoming::retry_asks_phone(0, &plain, now - 60, now));
    assert!(incoming::retry_asks_phone(1, &plain, 0, now));
    assert!(incoming::retry_asks_phone(1, &plain, now - 14 * 86400, now));
    assert!(!incoming::retry_asks_phone(
        1,
        &plain,
        now - 14 * 86400 - 1,
        now
    ));
    for kind in [
        "sender_drop",
        "acp_unavailable_fanout",
        "hosted",
        "bot_unavailable_fanout",
        "hosted_unavailable_fanout",
        "view_once_unavailable_fanout",
        "view_once",
    ] {
        assert!(
            !incoming::retry_asks_phone(1, &unavailable(&[("type", kind)]), now, now),
            "{kind}"
        );
    }
    assert!(!incoming::retry_asks_phone(
        1,
        &unavailable(&[("type", "other"), ("hosted", "true")]),
        now,
        now
    ));
    assert!(incoming::retry_asks_phone(
        1,
        &unavailable(&[("type", "other")]),
        now,
        now
    ));
    // Upstream master #3271: a `<bot>` child next to `<unavailable>` is bot
    // fanout; without `<unavailable>` it is no withheld message.
    let mut bot = unavailable(&[("type", "other")]);
    if let Some(baileys_rs::binary::NodeContent::Children(children)) = &mut bot.content {
        children.push(BinaryNode::new("bot"));
    }
    assert!(!incoming::retry_asks_phone(1, &bot, now, now));
    let lone_bot =
        BinaryNode::new("message").with_content(baileys_rs::binary::NodeContent::Children(vec![
            BinaryNode::new("bot"),
        ]));
    assert!(incoming::retry_asks_phone(1, &lone_bot, now, now));
}

/// Upstream master #3271: only a non-peer "absent" stub of a withheld kind is
/// planned as a withheld stub; a peer stanza, another stub or another kind is
/// left to the usual plan.
#[test]
fn only_absent_non_peer_withheld_messages_are_planned_as_stubs() {
    let node = |kind: &str| {
        BinaryNode::new("message").with_content(NodeContent::Children(vec![
            BinaryNode::new("unavailable").attr("type", kind),
        ]))
    };
    let envelope = |category: Option<&str>, reason: &str| messages::Envelope {
        message: proto::WebMessageInfo {
            message_stub_type: Some(proto::web_message_info::StubType::Ciphertext as i32),
            message_stub_parameters: vec![reason.into()],
            ..Default::default()
        },
        key_metadata: Default::default(),
        category: category.map(str::to_owned),
        retry_count: None,
        author: "200@s.whatsapp.net".into(),
        sender: String::new(),
        protobuf: false,
        status: Default::default(),
    };
    assert_eq!(
        incoming::withheld_plan(&envelope(None, incoming::NO_MESSAGE), &node("view_once")),
        Some(Plan::Withheld {
            reason: "view_once".into(),
            view_once: true
        })
    );
    assert_eq!(
        incoming::withheld_plan(
            &envelope(Some("peer"), incoming::NO_MESSAGE),
            &node("view_once")
        ),
        None
    );
    assert_eq!(
        incoming::withheld_plan(&envelope(None, incoming::MISSING_KEYS), &node("view_once")),
        None
    );
    assert_eq!(
        incoming::withheld_plan(&envelope(None, incoming::NO_MESSAGE), &node("other")),
        None
    );
}
