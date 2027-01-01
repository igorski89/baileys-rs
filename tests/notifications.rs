#[path = "support/json_numbers.rs"]
mod json_numbers;
use baileys_rs::{
    binary::{BinaryNode, NodeContent},
    notifications::{self, Effect},
    proto,
    socket::Event,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::future::BoxFuture;
use prost::Message;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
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
// JSON.stringify writes NaN as null.
fn number(value: f64) -> Value {
    if value.is_finite() {
        json!(value)
    } else {
        Value::Null
    }
}
fn events(effects: &[Effect]) -> Vec<Value> {
    let mut events = vec![];
    for effect in effects {
        match effect {
            Effect::GroupCreated(group) => {
                let mut chat = json!({"id": group.metadata.id});
                if let Some(subject) = &group.metadata.subject {
                    chat["name"] = json!(subject);
                }
                if let Some(baileys_rs::groups::Number(creation)) = group.metadata.creation {
                    chat["conversationTimestamp"] = creation.map_or(Value::Null, number);
                }
                events.push(json!({"name": "chats.upsert", "data": [chat]}));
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
                events.push(json!({"name": "groups.upsert", "data": [metadata]}));
            }
            Effect::Picture { id, removed } => events
                .push(json!({"name": "contacts.update", "data": [{
                "id": id, "imgUrl": if *removed { "removed" } else { "changed" }}]})),
            Effect::DisappearingMode { .. } | Effect::Notices(_) | Effect::Contacts(_) => {
                unreachable!("these account_sync rows are checked against upstream v7.4.0")
            }
            Effect::Blocklist { jid, add } => events
                .push(json!({"name": "blocklist.update", "data": {
                "blocklist": [jid], "type": if *add { "add" } else { "remove" }}})),
            Effect::Group(event) => {
                for (name, data) in Event::GroupEffects(vec![(**event).clone()])
                    .upstream()
                    .unwrap()
                {
                    events.push(json!({"name": name, "data": data}));
                }
            }
        }
    }
    events
}
#[test]
fn group_picture_and_account_notifications_match_original_handler() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/notifications.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 553);
    let mut pictures = 0;
    let mut groups = 0;
    let mut accounts = 0;
    for case in cases {
        let input = node(&case["node"]);
        // Picture notifications are checked against upstream master in
        // `picture_notifications_match_upstream_master`.
        if input.attrs.get("type").is_some_and(|t| t == "picture") {
            pictures += 1;
            continue;
        }
        // `w:gp2` notifications are checked against upstream v7.4.0 (#3395)
        // in `tests/group_notifications.rs`; these 7.3.1 rows predate it.
        if input.attrs.get("type").is_some_and(|t| t == "w:gp2") {
            groups += 1;
            continue;
        }
        // `account_sync` notifications are checked against upstream v7.4.0
        // (#3397) in `tests/account_notifications_74.rs`.
        // The blocklist rows are unchanged and still compared here.
        if input.attrs.get("type").is_some_and(|t| t == "account_sync")
            && input
                .all_children()
                .first()
                .is_none_or(|c| c.tag != "blocklist")
        {
            accounts += 1;
            continue;
        }
        let result = notifications::process(&input, fixture["me"].as_str().unwrap(), None);
        assert_eq!(result.is_err(), case["error"].as_bool().unwrap(), "{case}");
        let Ok(result) = result else { continue };
        assert_eq!(
            json_numbers::canonical(&json!(events(&result.effects))),
            json_numbers::canonical(&case["events"]),
            "{case}"
        );
        let expected: Vec<_> = case["upserts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|upsert| {
                assert_eq!(upsert["kind"], "append");
                proto::WebMessageInfo::decode(unhex(upsert["wire"].as_str().unwrap()).as_slice())
                    .unwrap()
            })
            .collect();
        assert_eq!(
            result.message.into_iter().collect::<Vec<_>>(),
            expected,
            "{case}"
        );
    }
    assert_eq!(pictures, 110);
    assert!(groups > 0);
    assert!(accounts > 0);
}
/// The picture cases of `notifications.json` run through upstream master's own
/// `handleNotification` at b3c2d0c5
/// (`scripts/generate-picture-notification-fixtures.mjs`): #3535's hash-only
/// children report nothing, and #3626 keeps a removal's author in the key.
#[test]
fn picture_notifications_match_upstream_master() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/notifications.json")).unwrap();
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/notifications_picture.json")).unwrap();
    let cases = cases.as_array().unwrap();
    assert_eq!(cases.len(), 110);
    let mut removals_with_author = 0;
    for case in cases {
        let input = node(&case["node"]);
        let result = notifications::process(&input, fixture["me"].as_str().unwrap(), None);
        assert_eq!(result.is_err(), case["error"].as_bool().unwrap(), "{case}");
        let Ok(result) = result else { continue };
        assert_eq!(
            json_numbers::canonical(&json!(events(&result.effects))),
            json_numbers::canonical(&case["events"]),
            "{case}"
        );
        let expected: Vec<_> = case["upserts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|upsert| {
                assert_eq!(upsert["kind"], "append");
                proto::WebMessageInfo::decode(unhex(upsert["wire"].as_str().unwrap()).as_slice())
                    .unwrap()
            })
            .collect();
        if expected.iter().any(|m| {
            m.key
                .as_ref()
                .and_then(|k| k.participant.as_deref())
                .is_some()
                && input.child("set").is_none()
        }) {
            removals_with_author += 1;
        }
        assert_eq!(
            result.message.into_iter().collect::<Vec<_>>(),
            expected,
            "{case}"
        );
    }
    assert_eq!(removals_with_author, 2);
}
/// Upstream #3535: a hash-only child reports nothing; one with neither a jid
/// nor a hash still names the sender.
#[test]
fn a_hash_only_picture_change_is_not_the_senders() {
    let picture = |child: BinaryNode| {
        let node = BinaryNode::new("notification")
            .attr("from", "200@lid")
            .attr("type", "picture")
            .attr("id", "N")
            .attr("t", "1")
            .with_content(NodeContent::Children(vec![child]));
        events(
            &notifications::process(&node, "100@s.whatsapp.net", None)
                .unwrap()
                .effects,
        )
    };
    assert!(picture(BinaryNode::new("set").attr("hash", "H").attr("id", "1")).is_empty());
    assert!(picture(BinaryNode::new("delete").attr("hash", "H")).is_empty());
    assert_eq!(
        picture(BinaryNode::new("set").attr("id", "1"))[0]["data"][0]["id"],
        "200@lid"
    );
    assert_eq!(
        picture(
            BinaryNode::new("set")
                .attr("jid", "300@lid")
                .attr("hash", "H")
        )[0]["data"][0]["id"],
        "300@lid"
    );
}
#[tokio::test]
async fn device_list_notifications_match_original_cache_and_session_effects() {
    use baileys_rs::{
        devices::{self, Cache, Change},
        jid::Jid,
    };
    let fixture: Value = serde_json::from_str(include_str!("fixtures/notifications.json")).unwrap();
    let cases = fixture["deviceCases"].as_array().unwrap();
    assert_eq!(cases.len(), 228);
    for case in cases {
        // Seeded under the fixture's own keys, which may be in the old format.
        let lists = MapStore::default();
        let cache = Cache::new(devices::Config {
            store: Some(devices::ExternalStore::new(lists.clone())),
            ..Default::default()
        });
        let seed = case["seed"].as_object().unwrap();
        for (key, entries) in seed {
            let devices = entries
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| {
                    devices::Device::from(Jid {
                        user: entry["user"].as_str().unwrap().into(),
                        server: entry["server"].as_str().unwrap().into(),
                        device: Some(entry["device"].as_u64().unwrap() as u16),
                        domain_type: u8::from(entry["server"] == "lid"),
                    })
                })
                .collect();
            lists.0.lock().unwrap().insert(key.clone(), devices);
        }
        // The socket deletes removed sessions per user before updating that user's cache.
        let mut deleted = vec![];
        let mut failed = false;
        if let Some(list) = devices::parse_notification(&node(&case["node"])) {
            for (user, entries) in &list.users {
                if list.change == Change::Remove {
                    if case["failDelete"] == true {
                        failed = true;
                        break;
                    }
                    deleted.push(
                        entries
                            .iter()
                            .map(|(raw, _)| raw.clone())
                            .collect::<Vec<_>>(),
                    );
                }
                let jids: Vec<_> = entries.iter().map(|(_, jid)| jid.clone()).collect();
                cache.apply_change(user, list.change, &jids).await.unwrap();
            }
        }
        assert_eq!(failed, case["error"].as_bool().unwrap(), "{case}");
        assert_eq!(json!(deleted), case["deleted"], "{case}");
        let expected = case["cache"].as_object().unwrap();
        for user in seed
            .keys()
            .chain(expected.keys())
            .chain([&"400@s.whatsapp.net".to_string()])
        {
            let actual = cache.cached(user).await.unwrap().map(|entries| {
                entries
                    .iter()
                    .map(|d| json!({"user": d.user, "server": d.server, "device": d.device}))
                    .collect::<Vec<_>>()
            });
            // A device-less JID is stored with upstream's undefined device; natively zero.
            let wanted = expected.get(user).map(|entries| {
                entries
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| json!({"user": e["user"], "server": e["server"], "device": e["device"].as_u64()}))
                    .collect::<Vec<_>>()
            });
            assert_eq!(actual, wanted, "{user} {case}");
        }
    }
}

#[derive(Clone, Default)]
struct MapStore(Arc<Mutex<HashMap<String, Vec<baileys_rs::devices::Device>>>>);
impl baileys_rs::devices::Store for MapStore {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Option<Vec<baileys_rs::devices::Device>>> {
        Box::pin(async move { self.0.lock().unwrap().get(key).cloned() })
    }
    fn set<'a>(
        &'a self,
        key: &'a str,
        devices: Vec<baileys_rs::devices::Device>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.0.lock().unwrap().insert(key.into(), devices);
        })
    }
    fn del<'a>(&'a self, key: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.0.lock().unwrap().remove(key);
        })
    }
    fn flush_all(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.0.lock().unwrap().clear() })
    }
}
#[test]
fn server_sync_lists_each_named_collection_once_as_upstream() {
    // Upstream 7.2.1: names, filter(Boolean), then a Set.
    let collection = |name: Option<&str>| {
        let node = BinaryNode::new("collection");
        match name {
            Some(name) => node.attr("name", name),
            None => node,
        }
    };
    let node = BinaryNode::new("notification")
        .attr("type", "server_sync")
        .with_content(NodeContent::Children(vec![
            collection(Some("regular_high")),
            collection(Some("")),
            collection(None),
            collection(Some("critical_block")),
            collection(Some("regular_high")),
        ]));
    assert_eq!(
        notifications::server_sync_collections(&node),
        ["regular_high", "critical_block"]
    );
}

/// Upstream master #3284: a `w:gp2` notification carries the LID-PN pairs of
/// the acting and listed participants (hosted kinds too, also in the stub's
/// participant JSON), and a revoked join request is the requester's own
/// withdrawal when the admin's number is theirs.
#[test]
fn group_notifications_carry_their_lid_pn_pairs() {
    use baileys_rs::binary::NodeContent;
    let notification = |child: BinaryNode, pn: &str| {
        BinaryNode::new("notification")
            .attr("id", "N")
            .attr("type", "w:gp2")
            .attr("from", "123@g.us")
            .attr("t", "1700000000")
            .attr("participant", "900@lid")
            .attr("participant_pn", pn)
            .with_content(NodeContent::Children(vec![child]))
    };
    let promote = BinaryNode::new("promote").with_content(NodeContent::Children(vec![
        BinaryNode::new("participant")
            .attr("jid", "901@hosted.lid")
            .attr("phone_number", "101@hosted"),
    ]));
    let steps = notifications::process(
        &notification(promote, "100@s.whatsapp.net"),
        "1@s.whatsapp.net",
        None,
    )
    .unwrap()
    .steps;
    // Upstream v7.4.0 (#3395): the pairs of every action, once, first.
    let Some(notifications::Step::Pairs(pairs)) = steps.first() else {
        panic!("no pairs first: {steps:?}")
    };
    let pairs: Vec<_> = pairs
        .iter()
        .map(|m| (m.lid.as_str(), m.pn.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [
            ("900@lid", "100@s.whatsapp.net"),
            ("901@hosted.lid", "101@hosted"),
        ]
    );
    let stub = |steps: &[notifications::Step]| {
        steps
            .iter()
            .find_map(|step| match step {
                notifications::Step::Message(m) => Some(m.message.clone()),
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(
        stub(&steps).message_stub_parameters,
        [json!({"id": "901@hosted.lid", "phoneNumber": "101@hosted", "admin": null}).to_string()]
    );
    // A requester (by number) revoking their own request, with the acting
    // side named by another LID.
    let revoke =
        BinaryNode::new("revoked_membership_requests").with_content(NodeContent::Children(vec![
            BinaryNode::new("participant")
                .attr("jid", "902@lid")
                .attr("phone_number", "102@s.whatsapp.net"),
        ]));
    let action = |pn: &str| {
        stub(
            &notifications::process(&notification(revoke.clone(), pn), "1@s.whatsapp.net", None)
                .unwrap()
                .steps,
        )
        .message_stub_parameters[1]
            .clone()
    };
    assert_eq!(action("102@s.whatsapp.net"), "revoked");
    assert_eq!(action("103@s.whatsapp.net"), "rejected");
}

/// Upstream master #3581 (4a3bb172): the self-primary check of an identity
/// change compares within one namespace, as `identity-change-handler.test.ts`.
#[test]
fn self_primary_identity_stays_in_one_namespace() {
    use baileys_rs::notifications::is_self_primary_identity as check;
    let (id, lid) = (Some("myuser:1@s.whatsapp.net"), Some("mylid:2@lid"));
    assert!(check("myuser@s.whatsapp.net", id, lid));
    assert!(check("mylid@lid", id, lid));
    // A LID matching our own LID counts even without an id.
    assert!(check("mylid@lid", None, lid));
    assert!(check("mylid@lid", Some(""), lid));
    assert!(check("mylid@hosted.lid", id, lid));
    // A contact LID with our number's digits, and a number with our LID's digits.
    let (id, lid) = (
        Some("15551234567:1@s.whatsapp.net"),
        Some("99999999999:2@lid"),
    );
    assert!(!check("15551234567@lid", id, lid));
    assert!(!check("15551234567@hosted.lid", id, lid));
    assert!(!check("99999999999@s.whatsapp.net", id, lid));
    assert!(!check("99999999999@hosted", id, lid));
    assert!(check("99999999999@lid", id, lid));
    assert!(check("15551234567@s.whatsapp.net", id, lid));
    // Without the matching own id nothing is self.
    assert!(!check("15551234567@s.whatsapp.net", None, lid));
    assert!(!check("99999999999@lid", id, None));
    assert!(!check("99999999999@lid", id, Some("")));
    // An empty own id is no id, even for a `from` that doesn't parse.
    assert!(!check("nonsense", Some(""), lid));
    assert!(!check("", Some(""), Some("")));
}
