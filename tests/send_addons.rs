//! Sending add-ons and statuses (roadmap track 8), against upstream 7.3.1's
//! own functions (`tests/fixtures/send_addons.json`,
//! `scripts/generate-send-addon-fixtures.mjs`): the vote, event answer and
//! poll option builders, the add-on `<meta>` markers, the group status and
//! mention helpers, `keep`/`unkeep` and `reminderOffsetSec` content, and
//! `generateWAMessageFromContent` with `groupStatus`. The sends themselves
//! are in `tests/socket_send_addons.rs`.
use baileys_rs::{
    messages::{
        addon_send::{self, AddonJids, VoteOption},
        generation::{self, ContentHooks, Options, content_from_json},
        status,
    },
    proto,
    proto_json::JsonField,
};
use prost::Message as _;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/send_addons.json")).unwrap()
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
fn message(v: &Value) -> proto::Message {
    proto::Message::decode(hex(v.as_str().unwrap()).as_slice()).unwrap()
}
const IV: [u8; 12] = [7; 12];
fn jids(f: &Value) -> AddonJids {
    AddonJids {
        original_sender: text(&f["jids"]["originalSender"]).unwrap(),
        addon_sender: text(&f["jids"]["addonSender"]).unwrap(),
    }
}
/// The outcome as the fixture records it: the message's bytes, or the error.
fn outcome(result: Result<proto::Message, addon_send::Error>) -> (bool, String) {
    match result {
        Ok(message) => (true, to_hex(&message.encode_to_vec())),
        Err(error) => {
            assert_eq!(error.status_code(), Some(400), "{error}");
            (false, error.to_string())
        }
    }
}
fn expected(result: &Value) -> (bool, String) {
    if result["ok"].as_bool().unwrap() {
        (true, text(&result["message"]).unwrap())
    } else {
        (false, text(&result["error"]).unwrap())
    }
}

#[test]
fn votes_are_built_as_upstream_builds_them() {
    let f = fixture();
    let secret = hex(f["secret"].as_str().unwrap());
    let now = f["now"].as_i64().unwrap();
    for case in f["builders"]["vote"].as_array().unwrap() {
        let options: Vec<_> = case["input"]["selectedOptions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| match o.as_str() {
                Some(name) => VoteOption::Name(name.into()),
                None => VoteOption::Hash(hex(o["hash"].as_str().unwrap())),
            })
            .collect();
        let got = addon_send::poll_vote_message(
            &key(&case["input"]["key"]),
            Some(&options),
            &secret,
            &jids(&f),
            &IV,
            now,
        );
        assert_eq!(outcome(got), expected(&case["result"]), "{case}");
    }
    let refused = addon_send::poll_vote_message(
        &key(&f["builders"]["vote"][0]["input"]["key"]),
        None,
        &secret,
        &jids(&f),
        &IV,
        now,
    );
    assert_eq!(
        outcome(refused).1,
        "pollVote.selectedOptions must be an array; pass an empty one to remove the vote"
    );
}

#[test]
fn event_answers_are_built_as_upstream_builds_them() {
    let f = fixture();
    let secret = hex(f["secret"].as_str().unwrap());
    let now = f["now"].as_i64().unwrap();
    for case in f["builders"]["event"].as_array().unwrap() {
        let input = &case["input"];
        let got = addon_send::event_response_message(
            &key(&input["key"]),
            input["response"].as_str().unwrap(),
            input["extraGuestCount"].as_f64(),
            &secret,
            &jids(&f),
            &IV,
            now,
        );
        assert_eq!(outcome(got), expected(&case["result"]), "{case}");
    }
}

#[test]
fn poll_options_are_built_as_upstream_builds_them() {
    let f = fixture();
    let secret = hex(f["secret"].as_str().unwrap());
    for case in f["builders"]["addOption"].as_array().unwrap() {
        let input = &case["input"];
        let got = addon_send::poll_add_option_message(
            &key(&input["key"]),
            input["name"].as_str().unwrap(),
            &secret,
            &AddonJids {
                original_sender: "801:3@lid".into(),
                addon_sender: "987654:7@lid".into(),
            },
            &IV,
            vec![7; 32],
        );
        assert_eq!(outcome(got), expected(&case["result"]), "{case}");
    }
}

#[test]
fn addon_meta_markers_match_upstream() {
    let f = fixture();
    for case in f["builders"]["meta"].as_array().unwrap() {
        let m = message(&case["message"]);
        fn attrs<V: AsRef<str>>(found: Option<Vec<(&str, V)>>) -> Option<Value> {
            found.map(|attrs| {
                Value::Object(
                    attrs
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), Value::from(v.as_ref())))
                        .collect(),
                )
            })
        }
        assert_eq!(
            attrs(addon_send::addon_meta_attrs(Some(&m))).unwrap_or(Value::Null),
            case["addon"],
            "{case}"
        );
        assert_eq!(
            attrs(addon_send::poll_add_option_meta_attrs(Some(&m))).unwrap_or(Value::Null),
            case["addOption"],
            "{case}"
        );
    }
}

#[test]
fn group_status_wrapping_matches_upstream() {
    let f = fixture();
    for case in f["status"].as_array().unwrap() {
        let m = message(&case["message"]);
        assert_eq!(
            status::is_group_status_addon(&m),
            case["addon"].as_bool().unwrap(),
            "{case}"
        );
        assert_eq!(
            to_hex(&status::wrap_group_status_message(m).encode_to_vec()),
            case["wrapped"].as_str().unwrap(),
            "{case}"
        );
    }
}

#[test]
fn mention_notices_match_upstream() {
    let f = fixture();
    for case in f["mentions"].as_array().unwrap() {
        let target = case["target"].as_str().unwrap();
        let got = status::status_mention_message(&key(&case["key"]), target);
        let result = &case["result"];
        match got {
            Ok(m) => {
                assert!(result["ok"].as_bool().unwrap(), "{case}");
                assert_eq!(to_hex(&m.encode_to_vec()), result["message"], "{case}");
                let (name, value) = status::status_mention_meta_attrs(target);
                assert_eq!(result["meta"][name], value, "{case}");
                assert_eq!(result["meta"].as_object().unwrap().len(), 1);
            }
            Err(error) => {
                assert!(!result["ok"].as_bool().unwrap(), "{case}");
                assert_eq!(error.to_string(), result["error"], "{case}");
            }
        }
    }
}

struct Fixed(i64);
impl ContentHooks for Fixed {
    fn now_ms(&self) -> Result<i64, generation::Error> {
        Ok(self.0)
    }
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![7; 32])
    }
}

#[tokio::test]
async fn keep_and_reminder_content_matches_upstream() {
    let f = fixture();
    let hooks = Fixed(f["now"].as_i64().unwrap());
    for case in f["content"].as_array().unwrap() {
        let result = &case["result"];
        let got = match content_from_json(&case["content"]) {
            Ok((content, modifiers)) => {
                generation::content(&content, &modifiers, &Default::default(), &hooks).await
            }
            Err(error) => Err(error),
        };
        match got {
            Ok(m) => {
                assert!(result["ok"].as_bool().unwrap(), "{case}: {m:?}");
                assert_eq!(to_hex(&m.encode_to_vec()), result["message"], "{case}");
            }
            Err(error) => {
                assert!(!result["ok"].as_bool().unwrap(), "{case}: {error}");
                assert_eq!(error.to_string(), result["error"], "{case}");
                assert_eq!(error.status_code(), Some(400));
            }
        }
    }
}

#[test]
fn group_status_generation_matches_upstream() {
    let f = fixture();
    let quoted = proto::WebMessageInfo::from_value(&f["quoted"]).unwrap();
    for case in f["fromContent"].as_array().unwrap() {
        let input = &case["input"];
        let options = Options {
            user_jid: "123456789:7@s.whatsapp.net".into(),
            message_id: Some("GEN1".into()),
            timestamp_seconds: Some(1_700_000_000),
            quoted: input["quoted"].as_bool().unwrap().then(|| quoted.clone()),
            ephemeral_expiration: input["ephemeralExpiration"].as_u64().map(|n| n as u32),
            group_status: input["groupStatus"].as_bool().unwrap(),
            ..Default::default()
        };
        let jid = input["jid"].as_str().unwrap();
        let got = generation::from_content(jid, message(&input["message"]), &options);
        let result = &case["result"];
        match got {
            Ok(full) => {
                assert!(result["ok"].as_bool().unwrap(), "{case}");
                assert_eq!(
                    to_hex(&full.message.as_ref().unwrap().encode_to_vec()),
                    result["message"],
                    "{case}"
                );
                assert_eq!(
                    generation::is_group_status_post(&full, options.group_status),
                    result["isGroupStatus"].as_bool().unwrap(),
                    "{case}"
                );
            }
            Err(error) => {
                assert!(!result["ok"].as_bool().unwrap(), "{case}");
                assert_eq!(error.to_string(), result["error"], "{case}");
                assert_eq!(error.status_code(), Some(400));
            }
        }
    }
}

/// Upstream refuses a negative `reminderOffsetSec`; a Rust caller can pass
/// one without going through JSON.
#[tokio::test]
async fn a_negative_reminder_is_refused() {
    let event = |offset| {
        generation::Content::Event(Box::new(generation::Event {
            name: "E".into(),
            start_time: 1_700_003_600,
            message_secret: Some(vec![5; 32]),
            reminder_offset_sec: Some(offset),
            ..Default::default()
        }))
    };
    let hooks = Fixed(1_700_000_000_000);
    let refused = generation::content(&event(-1), &Default::default(), &Default::default(), &hooks)
        .await
        .unwrap_err();
    assert_eq!(
        refused.to_string(),
        "event.reminderOffsetSec must be a whole number of seconds, 0 or more"
    );
    assert_eq!(refused.status_code(), Some(400));
    let sent = generation::content(&event(0), &Default::default(), &Default::default(), &hooks)
        .await
        .unwrap();
    let message = sent.event_message.unwrap();
    assert_eq!(message.has_reminder, Some(true));
    assert_eq!(message.reminder_offset_sec, Some(0));
}
