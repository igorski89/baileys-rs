//! Upstream v7.4.0's own `w:gp2` path (#3395: processGroupNotification,
//! handleGroupNotification and appendNotification), run over the 7.3.1
//! inputs of `notifications.json`, the actions #3395 added and notifications
//! with several actions (`scripts/generate-group-notification-fixtures-74.mjs`).
//! Every call the path makes into the socket is compared, in order: learned
//! pairs and usernames, events, and stub messages with their runtime keys.
#[path = "support/json_numbers.rs"]
mod json_numbers;
use baileys_rs::{
    binary::{BinaryNode, NodeContent},
    notifications::{self, Effect, Step},
    proto,
    socket::Event,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use serde_json::{Value, json};

fn node(v: &Value) -> BinaryNode {
    let mut n = BinaryNode::new(v["tag"].as_str().unwrap());
    n.attrs = serde_json::from_value(v["attrs"].clone()).unwrap();
    n.content = match &v["content"] {
        Value::Array(children) => Some(NodeContent::Children(children.iter().map(node).collect())),
        Value::String(text) => Some(NodeContent::Text(text.clone())),
        Value::Object(buffer) => Some(NodeContent::Bytes(
            STANDARD.decode(buffer["data"].as_str().unwrap()).unwrap(),
        )),
        _ => None,
    };
    n
}
fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn usernames(updates: &[baileys_rs::username::Update]) -> Value {
    json!(
        updates
            .iter()
            .map(|u| {
                let mut v = json!({});
                if let Some(id) = &u.id {
                    v["id"] = json!(id);
                }
                if let Some(username) = &u.username {
                    v["username"] = json!(username);
                }
                v
            })
            .collect::<Vec<_>>()
    )
}
fn event(name: &str, data: Value) -> Value {
    json!({"kind": "event", "data": {"name": name, "data": data}})
}
/// What our steps tell the socket to do, as the generator records upstream's.
fn log(steps: &[Step]) -> (Vec<Value>, Vec<proto::WebMessageInfo>) {
    let mut log = vec![];
    let mut messages = vec![];
    for step in steps {
        match step {
            Step::Pairs(pairs) => log.push(json!({"kind": "pairs", "data": pairs
                .iter()
                .map(|m| json!({"lid": m.lid, "pn": m.pn}))
                .collect::<Vec<_>>()})),
            Step::Usernames(updates) => {
                log.push(json!({"kind": "usernames", "data": usernames(updates)}))
            }
            Step::Effect(Effect::GroupCreated(group)) => {
                for (name, data) in Event::ChatsUpserted(vec![group.chat()]).upstream().unwrap() {
                    log.push(event(name, data));
                }
                log.push(json!({"kind": "first-sync", "data": [{"id": group.metadata.id}]}));
                let mut metadata = serde_json::to_value(&group.metadata).unwrap();
                for (name, value) in [
                    ("author", &group.author),
                    ("authorPn", &group.author_pn),
                    ("authorUsername", &group.author_username),
                ] {
                    if let Some(value) = value {
                        metadata[name] = json!(value);
                    }
                }
                log.push(event("groups.upsert", json!([metadata])));
            }
            Step::Effect(Effect::Group(e)) => {
                for (name, data) in Event::GroupEffects(vec![(**e).clone()]).upstream().unwrap() {
                    log.push(event(name, data));
                }
            }
            Step::Effect(other) => panic!("not a group effect: {other:?}"),
            Step::Message(stub) => {
                if !stub.key_usernames.is_empty() {
                    log.push(json!({"kind": "usernames", "data": usernames(&stub.key_usernames)}));
                }
                let mut key = json!({});
                let k = stub.message.key.as_ref().unwrap();
                for (name, v) in [
                    ("remoteJid", &k.remote_jid),
                    ("participant", &k.participant),
                ] {
                    if let Some(v) = v {
                        key[name] = json!(v);
                    }
                }
                key["fromMe"] = json!(k.from_me.unwrap());
                if let Some(id) = &k.id {
                    key["id"] = json!(id);
                }
                stub.key_metadata.apply(&mut key);
                messages.push(stub.message.clone());
                log.push(json!({"kind": "upsert", "data": {"kind": "append", "key": key}}));
            }
            Step::Failed { .. } => {
                log.push(json!({"kind": "warn", "data": "failed to process group action"}))
            }
        }
    }
    (log, messages)
}
#[test]
fn group_notifications_match_upstream_v7_4_0() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/group_notifications.json")).unwrap();
    let me = &fixture["me"];
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 1038);
    let (mut stubs, mut events, mut later_ids, mut failures) = (0, 0, 0, 0);
    for case in cases {
        assert!(!case["error"].as_bool().unwrap(), "{case}");
        let input = node(&case["node"]);
        let steps = notifications::process(&input, me["id"].as_str().unwrap(), me["lid"].as_str())
            .unwrap()
            .steps;
        // Key rotation is the socket's (tests/socket_group_key_rotation.rs);
        // learning no usernames is no call.
        let expected: Vec<Value> = case["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["kind"] != "rotate")
            .filter(|e| !(e["kind"] == "usernames" && e["data"].as_array().unwrap().is_empty()))
            .cloned()
            .collect();
        let (ours, messages) = log(&steps);
        let mut messages = messages.into_iter();
        assert_eq!(ours.len(), expected.len(), "{case}\nours: {ours:#?}");
        for (ours, expected) in ours.iter().zip(&expected) {
            if expected["kind"] == "upsert" {
                stubs += 1;
                let wire = proto::WebMessageInfo::decode(
                    unhex(expected["data"]["wire"].as_str().unwrap()).as_slice(),
                )
                .unwrap();
                assert_eq!(messages.next().unwrap(), wire, "{case}");
                assert_eq!(ours["data"]["key"], expected["data"]["key"], "{case}");
                if wire
                    .key
                    .as_ref()
                    .and_then(|k| k.id.as_deref())
                    .is_some_and(|id| id.contains('-'))
                {
                    later_ids += 1;
                }
                continue;
            }
            match expected["kind"].as_str() {
                Some("event") => events += 1,
                Some("warn") => failures += 1,
                _ => {}
            }
            assert_eq!(
                json_numbers::canonical(ours),
                json_numbers::canonical(expected),
                "{case}"
            );
        }
    }
    assert!(stubs > 500 && events > 300 && later_ids > 0 && failures > 0);
}

/// Upstream v7.4.0's `processMessage` on group stubs
/// (`scripts/generate-group-stub-fixtures-74.mjs`): a participant change
/// names us by number or, with our LID, by LID, and skips a pending join
/// (`participantsIncludesMe`); a join request carries the applicant's
/// username, community and system-message flag.
#[test]
fn group_stubs_match_upstream_v7_4_0() {
    use baileys_rs::messages::{group_effects, own::ChatUpdate};
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/group_stubs_74.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 48);
    let (mut read_only, mut pending) = (0, 0);
    for case in cases {
        let m = &case["message"];
        let message = proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: m["key"]["remoteJid"].as_str().map(Into::into),
                from_me: Some(false),
                id: m["key"]["id"].as_str().map(Into::into),
                participant: m["key"]["participant"].as_str().map(Into::into),
            }),
            participant: m["participant"].as_str().map(Into::into),
            message_timestamp: m["messageTimestamp"].as_u64(),
            message_stub_type: m["messageStubType"].as_i64().map(|t| t as i32),
            message_stub_parameters: m["messageStubParameters"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p.as_str().unwrap().to_owned())
                .collect(),
            ..Default::default()
        };
        let mut chat = ChatUpdate {
            id: "group@g.us".into(),
            ..Default::default()
        };
        let mut events = vec![];
        let result = group_effects::process(
            &message,
            None,
            case["me"]["id"].as_str().unwrap(),
            case["me"]["lid"].as_str(),
            &mut chat,
            |event| {
                for (name, data) in Event::GroupEffects(vec![event]).upstream().unwrap() {
                    events.push(json!({"name": name, "data": data}));
                }
            },
        );
        assert_eq!(result.is_err(), !case["error"].is_null(), "{case}");
        if let Some(read) = chat.read_only {
            read_only += 1;
            events.push(
                json!({"name": "chats.update", "data": [{"id": "group@g.us", "readOnly": read}]}),
            );
        }
        if case.to_string().contains("joinRequestPending") {
            pending += 1;
        }
        assert_eq!(json!(events), case["events"], "{case}");
    }
    assert!(read_only > 10 && pending > 0);
}

/// Upstream v7.4.0's `handleGroupPropertyNotification` (#3395,
/// `scripts/generate-group-property-fixtures-74.mjs`): the five MEX group
/// property notifications, with when and by whom; anything malformed is
/// dropped.
#[test]
fn group_property_notifications_match_upstream_v7_4_0() {
    use baileys_rs::{
        messages::group_effects::{Author, Change, GroupEvent},
        newsletters::{self, Effect},
    };
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/group_properties_74.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 496);
    let mut published = 0;
    for case in cases {
        let node = BinaryNode::new("notification")
            .attr("type", "mex")
            .attr("id", "X")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("update")
                    .attr("op_name", case["op"].as_str().unwrap())
                    .with_content(NodeContent::Text(json!({"data": case["data"]}).to_string())),
            ]));
        let mut events = vec![];
        for effect in newsletters::mex_notification(&node, 0.0).unwrap() {
            let Effect::GroupProperty {
                id,
                update,
                author,
                author_pn,
            } = effect
            else {
                panic!("{effect:?}")
            };
            let event = GroupEvent::Changed {
                id,
                author: Author {
                    jid: author,
                    pn: author_pn,
                    username: None,
                },
                change: Change::Fields(update),
            };
            for (name, data) in Event::GroupEffects(vec![event]).upstream().unwrap() {
                events.push(json!({"name": name, "data": data}));
            }
        }
        published += events.len();
        assert_eq!(
            json_numbers::canonical(&json!(events)),
            json_numbers::canonical(&case["events"]),
            "{case}"
        );
    }
    assert_eq!(published, 35);
}

/// Upstream v7.4.0 #3394 (84a611a9, c09f9a35): a MEX community owner change
/// is `groups.update` with the new owner (the former owner's details set to
/// undefined, so left out when published) and then `community.owner.update`,
/// as upstream's own `NotificationCommunityOwnerUpdate` branch emits them
/// (tests/fixtures/community_owner_74.json, written by
/// scripts/generate-community-owner-fixtures-74.mjs).
#[test]
fn community_owner_changes_are_reported_as_upstream() {
    use baileys_rs::{
        binary::{BinaryNode, NodeContent},
        newsletters::{self, Effect},
    };
    /// What `JSON.stringify` writes: the undefined fields left out.
    fn published(value: &Value) -> Value {
        match value {
            Value::Object(map) => Value::Object(
                map.iter()
                    .filter(|(_, v)| v.get("$undefined").is_none())
                    .map(|(k, v)| (k.clone(), published(v)))
                    .collect(),
            ),
            Value::Array(list) => Value::Array(list.iter().map(published).collect()),
            other => other.clone(),
        }
    }
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/community_owner_74.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 65);
    let mut published_events = 0;
    for case in cases {
        let node = BinaryNode::new("notification")
            .attr("type", "mex")
            .attr("id", "X")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("update")
                    .attr("op_name", case["op"].as_str().unwrap())
                    .with_content(NodeContent::Text(json!({"data": case["data"]}).to_string())),
            ]));
        let mut events = vec![];
        for effect in newsletters::mex_notification(&node, 0.0).unwrap() {
            let Effect::CommunityOwner {
                id,
                events: effects,
            } = effect
            else {
                panic!("{effect:?}")
            };
            // The socket's ignore rule.
            if case["ignored"].as_str() == Some(id.as_str()) {
                continue;
            }
            for (name, data) in Event::GroupEffects(effects).upstream().unwrap() {
                events.push(json!({"name": name, "data": data}));
            }
        }
        published_events += events.len();
        // The undefined fields are what upstream's groups.update clears.
        for event in case["events"].as_array().unwrap() {
            if event["name"] == "groups.update" {
                for field in ["ownerPn", "ownerUsername", "owner_country_code"] {
                    assert_eq!(event["data"][0][field], json!({"$undefined": true}));
                }
            }
        }
        assert_eq!(
            json_numbers::canonical(&json!(events)),
            json_numbers::canonical(&published(&case["events"])),
            "{case}"
        );
    }
    assert_eq!(published_events, 54);
}
