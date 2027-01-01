//! `messages::addon` against upstream's `decryptMessageAddon`, run by
//! `scripts/generate-message-addon-fixtures.mjs` on inputs cleaned by 7.3.1's
//! `cleanMessage`: every case is compared with the run patched with the master
//! hunks taken early, and the cases where that run differs from 7.3.1 are
//! listed. Stored parents go through the real store, app parents through a
//! fixed list; every parent and LID/PN lookup is compared, in order.
use baileys_rs::{
    auth::SqliteAuthStore,
    jid,
    messages::{
        addon::{self, Content, Lookups, Me, Parent, Source},
        secrets::Store,
    },
    proto,
};
use prost::Message as _;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/message_addons.json")).unwrap()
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
fn to_hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}
const NOW_S: u64 = 1_800_000_000;

struct Fake<'a> {
    me: Option<&'a str>,
    store: Store,
    app: Vec<(proto::MessageKey, Option<proto::Message>)>,
    map: &'a BTreeMap<String, String>,
    trace: RefCell<Vec<Value>>,
}
/// The generator's `sameKey`: chat, id and fromMe, and the sender unless ours.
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
        self.trace
            .borrow_mut()
            .push(json!({"op": "stored", "key": key_json(key)}));
        self.store.get(key, self.me, NOW_S).map(Parent::from)
    }
    fn app_parent(&self, key: &proto::MessageKey) -> Option<Parent> {
        self.trace
            .borrow_mut()
            .push(json!({"op": "app", "key": key_json(key)}));
        // A lookup that throws is a miss, as a message that isn't there.
        self.app
            .iter()
            .find(|(k, _)| same_key(k, key))
            .and_then(|(_, m)| m.as_ref())
            .map(Parent::from_message)
    }
    fn alternate(&self, plain: &str) -> Option<String> {
        let op = if plain.ends_with("@lid") { "pn" } else { "lid" };
        self.trace
            .borrow_mut()
            .push(json!({"op": op, "jid": plain}));
        self.map.get(plain).cloned()
    }
}

fn expected_content(kind: &str, bytes: &[u8]) -> Content {
    match kind {
        "pollVote" => Content::PollVote(proto::message::PollVoteMessage::decode(bytes).unwrap()),
        "encReaction" => Content::Reaction(proto::message::ReactionMessage::decode(bytes).unwrap()),
        "eventResponse" => {
            Content::EventResponse(proto::message::EventResponseMessage::decode(bytes).unwrap())
        }
        _ => Content::Message(Box::new(proto::Message::decode(bytes).unwrap())),
    }
}

/// Runs one case; the result as the fixture records it, and the parent source.
fn run(case: &Value, map: &BTreeMap<String, String>) -> (Value, Option<Content>, Option<Source>) {
    let me = Me {
        id: case["me"]["id"].as_str().unwrap(),
        lid: case["me"]["lid"].as_str(),
    };
    let auth = SqliteAuthStore::in_memory().unwrap();
    let store = Store::new(auth);
    for s in case["stored"].as_array().unwrap() {
        let message =
            proto::Message::decode(hex(s["message"].as_str().unwrap()).as_slice()).unwrap();
        store.remember(
            &key(&s["key"]),
            Some(&message),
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
            let message = match a["message"].as_str() {
                Some("throw") | None => None,
                Some(m) => Some(proto::Message::decode(hex(m).as_slice()).unwrap()),
            };
            (key(&a["key"]), message)
        })
        .collect();
    let fake = Fake {
        me: Some(me.id),
        store,
        app,
        map,
        trace: RefCell::new(vec![]),
    };
    let result = if case["bot"].is_object() {
        let b = &case["bot"];
        let ciphertext = hex(b["ciphertext"].as_str().unwrap());
        let input = addon::BotInput {
            ciphertext: &ciphertext,
            author: b["author"].as_str().unwrap(),
            target_id: b["targetId"].as_str().unwrap(),
            target_sender_jid: b["targetSenderJid"].as_str(),
            target_chat_jid: b["targetChatJid"].as_str(),
            target_chat_lid: b["targetChatLid"].as_str(),
            edit_target_id: b["editTargetId"].as_str(),
            edit_type: b["editType"].as_str(),
        };
        addon::decrypt_bot(&key(&case["key"]), &input, me, &fake)
    } else {
        let message =
            proto::WebMessageInfo::decode(hex(case["message"].as_str().unwrap()).as_slice())
                .unwrap();
        let input = addon::Input {
            key: message.key.as_ref().unwrap(),
            participant_alt: case["alt"]["participantAlt"].as_str(),
            remote_jid_alt: case["alt"]["remoteJidAlt"].as_str(),
            message: message.message.as_ref(),
            message_timestamp: message.message_timestamp,
        };
        addon::decrypt(&input, me, &fake)
    };
    let lookups = Value::Array(fake.trace.take());
    match result {
        Ok(d) => (
            json!({
                "ok": true, "kind": d.kind.as_str(), "reason": null,
                "targetKey": key_json(&d.target_key),
                "usedJids": {"original": d.used_jids.original, "addon": d.used_jids.addon},
                "index": d.index,
                "plaintext": to_hex(&d.plaintext), "lookups": lookups,
            }),
            Some(d.content),
            Some(d.source),
        ),
        Err(f) => (
            json!({
                "ok": false, "kind": f.kind.map(|k| k.as_str()), "reason": f.reason.as_str(),
                "targetKey": f.target_key.as_ref().map(key_json),
                "usedJids": null, "index": null, "plaintext": null, "lookups": lookups,
            }),
            None,
            None,
        ),
    }
}

/// Plaintexts protobufjs decodes and prost refuses, so they fail as
/// `decode-failed`: strings that are not UTF-8 (protobufjs puts replacement
/// characters in), and a known field with the wrong wire type (protobufjs reads
/// it by its field number alone).
const DECODE_DEVIATIONS: &[&str] = &[
    "reaction, invalid UTF-8 text",
    "reaction, wrong wire type",
    "comment, invalid UTF-8",
    "Meta AI reply, invalid UTF-8",
];

#[test]
fn add_ons_decrypt_as_upstream_with_the_master_hunks() {
    let f = fixture();
    let mut map: BTreeMap<String, String> = BTreeMap::new();
    for side in ["lidMap", "pnMap"] {
        for (k, v) in f[side].as_object().unwrap() {
            map.insert(k.clone(), v.as_str().unwrap().to_owned());
        }
    }
    let cases = f["cases"].as_array().unwrap();
    assert!(cases.len() >= 150);
    let (mut ok, mut deviations) = (0, 0);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let expected = &case["master"];
        let (got, content, source) = run(case, &map);
        let mut want = expected.clone();
        want.as_object_mut().unwrap().remove("message");
        if DECODE_DEVIATIONS.contains(&name) {
            // protobufjs decodes these; prost refuses them (SHORTCOMINGS.md).
            assert_eq!(expected["ok"], true, "{name}");
            let w = want.as_object_mut().unwrap();
            for (field, value) in [
                ("ok", json!(false)),
                ("reason", json!("decode-failed")),
                ("usedJids", Value::Null),
                ("index", Value::Null),
                ("plaintext", Value::Null),
            ] {
                w.insert(field.into(), value);
            }
            assert_eq!(got, want, "{name}");
            deviations += 1;
            continue;
        }
        assert_eq!(got, want, "{name}");
        if let Some(content) = content {
            ok += 1;
            let kind = expected["kind"].as_str().unwrap();
            let bytes = hex(expected["message"].as_str().unwrap());
            assert_eq!(content, expected_content(kind, &bytes), "{name}: message");
            // The parent came from the last parent lookup made.
            let last = expected["lookups"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find_map(|l| l["key"].is_object().then(|| l["op"].as_str().unwrap()))
                .unwrap();
            let from_store = matches!(source, Some(Source::Stored | Source::StoredAlternate));
            assert_eq!(from_store, last == "stored", "{name}: source {source:?}");
        }
    }
    assert!(ok >= 100, "{ok} decrypted");
    assert_eq!(deviations, DECODE_DEVIATIONS.len());
}

/// The cases the master hunks change, so a regenerated fixture that moves them
/// shows here.
#[test]
fn master_hunks_change_only_bot_replies_and_added_options() {
    let f = fixture();
    let differs: Vec<&str> = f["masterDiffers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(
        differs,
        [
            // 199b5915: an added option needs a name and the poll's own key.
            "pollAddOption: by the author",
            "pollAddOption: by someone else",
            "pollAddOption: edited key id mismatch is not checked",
            // b3b881e5: the author must be a bot JID.
            "author 13135550002:3@c.us",
            "author 1313555000@s.whatsapp.net",
            "author 13135550002@lid",
            "author 200@s.whatsapp.net",
            "author 2000@lid",
            // b3b881e5: the normalised target sender is a candidate too.
            "group reply to us, target sender our hosted LID",
            // 721f439e: the LID chat first, then the other form.
            "inline reply, prompt under the PN chat",
            "inline reply, prompt under the LID chat",
            "inline reply, prompt under both",
            "inline reply, LID chat only",
            "inline reply, LID chat only, prompt under PN",
            "inline reply, mapped chats",
            "inline reply, mapped chats, prompt missing",
            "inline reply, neither",
            "inline reply to our message, target sender",
        ]
    );
    for case in f["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        assert_eq!(
            case["baseline"] != case["master"],
            differs.contains(&name),
            "{name}"
        );
    }
}

#[test]
fn bot_jids_are_upstream_masters() {
    for (jid, bot) in [
        ("867051314767696@bot", true),
        ("1@bot", true),
        ("13135550002@c.us", true),
        ("13135550002:3@c.us", false),
        ("13135550002@s.whatsapp.net", true),
        ("13135550002:3@s.whatsapp.net", true),
        ("13135550002_1:3@s.whatsapp.net", true),
        ("13165550042@s.whatsapp.net", true),
        ("131655500421@s.whatsapp.net", false),
        ("1313555000@s.whatsapp.net", false),
        ("13135550002@lid", false),
        ("13135550002@hosted", false),
        ("13135550002", false),
        ("", false),
    ] {
        assert_eq!(jid::is_bot_jid(jid), bot, "{jid}");
    }
}

#[test]
fn candidates_follow_wa_web_order() {
    let forms = |v: &Value| addon::Forms {
        stored: v["stored"].as_str().unwrap().into(),
        lid: text(&v["lid"]),
        pn: text(&v["pn"]),
    };
    let orders = fixture()["candidateOrders"].as_array().unwrap().clone();
    assert_eq!(orders.len(), 64);
    for case in orders {
        let pairs = addon::candidates(&forms(&case["original"]), &forms(&case["addon"]));
        let pairs: Vec<Value> = pairs.into_iter().map(|(a, b)| json!([a, b])).collect();
        assert_eq!(Value::Array(pairs), case["pairs"], "{case}");
    }
}

#[test]
fn kinds_and_reasons_use_upstream_strings() {
    use addon::{Kind, Reason};
    assert_eq!(Kind::PollAddOption.as_str(), "pollAddOption");
    assert_eq!(Kind::BotMessage.use_case(), None);
    assert_eq!(Reason::OutsideEditWindow.as_str(), "outside-edit-window");
    assert!(Reason::ParentMissing.is_expected() && !Reason::DecryptFailed.is_expected());
    assert_eq!(addon::MESSAGE_EDIT_WINDOW_SECONDS, 1200);
}
