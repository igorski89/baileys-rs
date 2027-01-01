//! What a received add-on emits with `Config::decrypt_addons`, against
//! upstream 7.3.1's `cleanMessage` and `processMessageAddon` (with master's
//! 91aa7e8d), as `scripts/generate-message-addon-fixtures.mjs` runs them:
//! `incoming::clean_with_addons` on the raw message, then `addon::decrypt`,
//! `addon::emission` and `Emission::into_event`, compared through
//! `Event::upstream()` with the events upstream emits unbuffered, and the
//! log level of what emits nothing. The buffered events are compared in
//! tests/socket_message_addons.rs, through the socket.
use baileys_rs::{
    auth::SqliteAuthStore,
    messages::{
        self, KeyMetadata,
        addon::{self, Emission, Lookups, Me, Parent},
        incoming, own,
        secrets::Store,
    },
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap};
#[path = "support/json_numbers.rs"]
mod numbers;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/message_addon_events.json")).unwrap()
}
fn text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}
fn key(v: &Value) -> proto::MessageKey {
    proto::MessageKey {
        remote_jid: text(&v["remoteJid"]),
        from_me: v["fromMe"].as_bool(),
        id: text(&v["id"]),
        participant: text(&v["participant"]),
    }
}
fn key_json(k: &proto::MessageKey) -> Value {
    json!({"remoteJid": k.remote_jid, "fromMe": k.from_me, "id": k.id, "participant": k.participant})
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
const NOW_S: u64 = 1_800_000_000;

struct Fake<'a> {
    me: &'a str,
    store: Store,
    app: Vec<(proto::MessageKey, Option<proto::Message>)>,
    map: &'a BTreeMap<String, String>,
    asked: RefCell<Vec<Value>>,
}
fn same_key(a: &proto::MessageKey, b: &proto::MessageKey) -> bool {
    let mine = |k: &proto::MessageKey| k.from_me == Some(true);
    a.remote_jid == b.remote_jid
        && a.id == b.id
        && mine(a) == mine(b)
        && (mine(a)
            || a.participant.as_deref().unwrap_or("") == b.participant.as_deref().unwrap_or(""))
}
impl Lookups for Fake<'_> {
    fn stored_parent(&self, key: &proto::MessageKey) -> Option<Parent> {
        self.store.get(key, Some(self.me), NOW_S).map(Parent::from)
    }
    fn app_parent(&self, key: &proto::MessageKey) -> Option<Parent> {
        self.asked.borrow_mut().push(key_json(key));
        self.app
            .iter()
            .find(|(k, _)| same_key(k, key))
            .and_then(|(_, m)| m.as_ref())
            .map(Parent::from_message)
    }
    fn alternate(&self, plain: &str) -> Option<String> {
        self.map.get(plain).cloned()
    }
}

/// The key's receive properties, as the generator gives them.
pub fn alt(case: &Value) -> KeyMetadata {
    KeyMetadata {
        participant_alt: text(&case["alt"]["participantAlt"]),
        remote_jid_alt: text(&case["alt"]["remoteJidAlt"]),
        ..Default::default()
    }
}
/// What `processMessageAddon` logs about an add-on: the level and message.
fn logged(case: &Value) -> Vec<(String, String)> {
    case["unbuffered"]["logs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|l| l["msg"] != "addon: parent lookup failed")
        .map(|l| (text(&l["level"]).unwrap(), text(&l["msg"]).unwrap()))
        .collect()
}

/// Plaintexts protobufjs decodes and prost refuses (SHORTCOMINGS.md; see
/// tests/message_addons.rs): upstream emits them, we log `decode-failed`.
const DECODE_DEVIATIONS: &[&str] = &[
    "reaction, invalid UTF-8 text",
    "reaction, wrong wire type",
    "comment, invalid UTF-8",
];

/// Valid poll option additions: upstream master emits a `messages.update`
/// with `pollAddOption` (#3226, parked here, SHORTCOMINGS.md), so here they
/// decrypt and log that they have no event mapping. The invalid ones of
/// 199b5915 are compared as they come.
const ADD_OPTION_EVENTS_PARKED: &[&str] = &[
    "pollAddOption: option with the poll key",
    "pollAddOption: option name of 2500 units",
    "pollAddOption: option name of 1250 emoji",
    "pollAddOption: poll key in another 1:1 chat",
    "pollAddOption: group, poll key in the group",
    "pollAddOption: group, poll key without a chat",
];

#[test]
fn emitted_add_on_events_match_process_message_addon() {
    let fixture = fixture();
    let map: BTreeMap<String, String> = fixture["lidMap"]
        .as_object()
        .unwrap()
        .iter()
        .chain(fixture["pnMap"].as_object().unwrap())
        .map(|(k, v)| (k.clone(), text(v).unwrap()))
        .collect();
    let cases = fixture["cases"].as_array().unwrap();
    assert!(cases.len() >= 100);
    let mut emitted: BTreeMap<&str, usize> = BTreeMap::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        if DECODE_DEVIATIONS.contains(&name) {
            continue;
        }
        let me = Me {
            id: case["me"]["id"].as_str().unwrap(),
            lid: case["me"]["lid"].as_str(),
        };
        // cleanMessage, add-on target keys included.
        let mut message =
            proto::WebMessageInfo::decode(hex(case["raw"].as_str().unwrap()).as_slice()).unwrap();
        incoming::clean_with_addons(&mut message, me.id, me.lid.unwrap_or("")).unwrap();
        let cleaned =
            proto::WebMessageInfo::decode(hex(case["message"].as_str().unwrap()).as_slice())
                .unwrap();
        assert_eq!(message, cleaned, "{name}: cleaned message");

        let store = Store::new(SqliteAuthStore::in_memory().unwrap());
        for s in case["stored"].as_array().unwrap() {
            let parent =
                proto::Message::decode(hex(s["message"].as_str().unwrap()).as_slice()).unwrap();
            store.remember(
                &key(&s["key"]),
                Some(&parent),
                s["timestampS"].as_u64(),
                None,
                Some(me.id),
            );
        }
        let app = case["app"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| {
                let parent = match a["message"].as_str() {
                    Some("throw") | None => None,
                    Some(m) => Some(proto::Message::decode(hex(m).as_slice()).unwrap()),
                };
                (key(&a["key"]), parent)
            })
            .collect();
        let fake = Fake {
            me: me.id,
            store,
            app,
            map: &map,
            asked: RefCell::new(vec![]),
        };
        let key_metadata = alt(case);
        let input = addon::Input {
            key: message.key.as_ref().unwrap(),
            participant_alt: key_metadata.participant_alt.as_deref(),
            remote_jid_alt: key_metadata.remote_jid_alt.as_deref(),
            message: message.message.as_ref(),
            message_timestamp: message.message_timestamp,
        };
        // processMessage's branch order.
        let result = if addon::takes_branch(message.message.as_ref()) {
            addon::decrypt(&input, me, &fake)
        } else {
            Err(addon::Failure {
                reason: addon::Reason::NotAddon,
                kind: None,
                target_key: None,
            })
        };
        // Upstream's consent check also asks the app for the poll (parked).
        let asked = fake.asked.take();
        if !ADD_OPTION_EVENTS_PARKED.contains(&name) {
            assert_eq!(
                json!(asked),
                case["unbuffered"]["app"],
                "{name}: app lookups"
            );
        }
        let envelope = messages::Envelope {
            message: message.clone(),
            key_metadata: key_metadata.clone(),
            category: None,
            retry_count: None,
            author: String::new(),
            sender: String::new(),
            protobuf: false,
            status: Default::default(),
        };
        let metadata = messages::EnvelopeMetadata::from(&envelope);
        let (events, logs) = match result {
            // processMessage takes another branch.
            Err(failure) if failure.reason == addon::Reason::NotAddon => (vec![], vec![]),
            Err(failure) => {
                let level = if failure.reason.is_expected() {
                    "debug"
                } else {
                    "warn"
                };
                (
                    vec![],
                    vec![(
                        level.to_owned(),
                        "could not decrypt message addon".to_owned(),
                    )],
                )
            }
            Ok(decrypted) => {
                let emission = addon::emission(&message, Some(&key_metadata), decrypted);
                let logs = match emission {
                    Emission::EditWithoutMessage => vec![(
                        "warn".to_owned(),
                        "decrypted edit carries no edited message".to_owned(),
                    )],
                    Emission::Unmapped => vec![(
                        "debug".to_owned(),
                        "decrypted message addon has no event mapping".to_owned(),
                    )],
                    _ => vec![],
                };
                let events = emission
                    .into_event(own::UpsertKind::Notify, Some(&metadata))
                    .map(|event| event.upstream().unwrap())
                    .unwrap_or_default();
                (events, logs)
            }
        };
        if ADD_OPTION_EVENTS_PARKED.contains(&name) {
            assert_eq!(
                logs,
                [(
                    "debug".to_owned(),
                    "decrypted message addon has no event mapping".to_owned()
                )],
                "{name}: logs"
            );
            assert!(events.is_empty(), "{name}: events");
            assert_eq!(case["unbuffered"]["events"][0]["name"], "messages.update");
            continue;
        }
        assert_eq!(logs, logged(case), "{name}: logs");
        let actual: Vec<Value> = events
            .into_iter()
            .map(|(name, data)| json!({"name": name, "data": numbers::canonical(&data)}))
            .collect();
        // A plain reaction takes processMessage's reaction branch, which is
        // compared with the socket (tests/socket_message_addons.rs).
        let reaction_branch = baileys_rs::relay::normalize(message.message.as_ref())
            .is_some_and(|m| m.reaction_message.is_some());
        let expected: Vec<Value> = case["unbuffered"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|_| !reaction_branch)
            .map(|e| json!({"name": e["name"], "data": numbers::canonical(&e["data"])}))
            .collect();
        assert_eq!(actual, expected, "{name}: events");
        for e in &actual {
            *emitted
                .entry(if e["name"] == "messages.update" {
                    if e["data"][0]["update"].get("pollUpdates").is_some() {
                        "vote"
                    } else if e["data"][0]["update"].get("eventResponses").is_some() {
                        "response"
                    } else {
                        "edit"
                    }
                } else if e["name"] == "messages.reaction" {
                    "reaction"
                } else {
                    "comment"
                })
                .or_default() += 1;
        }
    }
    // Every kind that emits is covered.
    for kind in ["vote", "response", "reaction", "edit", "comment"] {
        assert!(
            emitted.get(kind).copied().unwrap_or(0) >= 3,
            "{kind}: {emitted:?}"
        );
    }
}

#[test]
fn flag_off_clean_leaves_add_on_target_keys_alone() {
    let fixture = fixture();
    let mut changed = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let me = case["me"]["id"].as_str().unwrap();
        let lid = case["me"]["lid"].as_str().unwrap_or("");
        let raw =
            proto::WebMessageInfo::decode(hex(case["raw"].as_str().unwrap()).as_slice()).unwrap();
        let (mut plain, mut addons) = (raw.clone(), raw);
        // The flag-off clean refuses our own vote without a poll key, which
        // upstream's (and the flag-on one) lets through.
        if incoming::clean(&mut plain, me, lid).is_err() {
            assert_eq!(case["name"], "our vote without a target key");
            continue;
        }
        incoming::clean_with_addons(&mut addons, me, lid).unwrap();
        let content = |m: &proto::WebMessageInfo| {
            let c = baileys_rs::relay::normalize(m.message.as_ref())
                .cloned()
                .unwrap_or_default();
            (
                c.enc_reaction_message,
                c.enc_comment_message,
                c.enc_event_response_message,
                c.secret_encrypted_message,
            )
        };
        // Everything but those keys is cleaned alike.
        let mut without = addons.clone();
        if content(&plain) != content(&addons) {
            changed += 1;
            without.message = plain.message.clone();
        }
        assert_eq!(without, plain, "{}", case["name"]);
    }
    assert!(changed >= 30, "{changed}");
}
