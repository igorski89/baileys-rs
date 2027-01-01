//! Username helpers against upstream 7.2.4's own code
//! (`scripts/generate-username-fixtures.mjs`).
use baileys_rs::username::{self, Known, Update};
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/username.json")).unwrap()
}
fn text(v: &Value) -> Option<&str> {
    v.as_str()
}
fn update_json(update: &Update) -> Value {
    json!({
        "id": update.id,
        // upstream leaves `undefined` where there is nothing; the fixture's JSON drops it
        "username": match &update.username { None => Value::Null, Some(None) => Value::Null, Some(Some(u)) => json!(u) },
    })
}
fn strip(expected: &Value) -> Vec<Value> {
    expected
        .as_array()
        .unwrap()
        .iter()
        .map(|u| json!({"id": u.get("id").cloned().unwrap_or(Value::Null), "username": u.get("username").cloned().unwrap_or(Value::Null)}))
        .collect()
}

#[test]
fn validation_keys_and_normalising_match_upstream() {
    let f = fixture();
    for case in f["validate"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        assert_eq!(
            username::validate(name).map(|e| e.as_str()),
            text(&case["error"]),
            "{name}"
        );
    }
    for case in f["keys"].as_array().unwrap() {
        let key = case["key"].as_str().unwrap();
        assert_eq!(
            username::is_username_key(key),
            case["valid"].as_bool().unwrap(),
            "{key}"
        );
    }
    for case in f["normalize"].as_array().unwrap() {
        assert_eq!(
            username::normalize(case["name"].as_str().unwrap()),
            case["normalized"].as_str().unwrap()
        );
    }
}

#[test]
fn usernames_from_message_keys_and_group_metadata_match_upstream() {
    let f = fixture();
    for case in f["messageKeys"].as_array().unwrap() {
        let k = &case["key"];
        let key = baileys_rs::proto::MessageKey {
            remote_jid: text(&k["remoteJid"]).map(str::to_owned),
            participant: text(&k["participant"]).map(str::to_owned),
            ..Default::default()
        };
        let metadata = baileys_rs::messages::KeyMetadata {
            remote_jid_alt: text(&k["remoteJidAlt"]).map(str::to_owned),
            remote_jid_username: text(&k["remoteJidUsername"]).map(str::to_owned),
            participant_alt: text(&k["participantAlt"]).map(str::to_owned),
            participant_username: text(&k["participantUsername"]).map(str::to_owned),
            ..Default::default()
        };
        let got: Vec<Value> = username::message_key_usernames(&key, &metadata)
            .iter()
            .map(update_json)
            .collect();
        assert_eq!(got, strip(&case["expected"]), "{k}");
    }
    for case in f["groups"].as_array().unwrap() {
        let m = &case["metadata"];
        let mut metadata: baileys_rs::groups::Metadata = serde_json::from_value(json!({
            "id": m["id"], "addressingMode": "pn", "subjectTime": null, "size": null, "creation": null, "restrict": false, "announce": false, "isCommunity": false, "isCommunityAnnounce": false, "joinApprovalMode": false, "memberAddMode": false,
            "participants": [],
        }))
        .unwrap();
        metadata.owner = text(&m["owner"]).map(str::to_owned);
        metadata.owner_username = text(&m["ownerUsername"]).map(str::to_owned);
        metadata.subject_owner = text(&m["subjectOwner"]).map(str::to_owned);
        metadata.subject_owner_username = text(&m["subjectOwnerUsername"]).map(str::to_owned);
        metadata.desc_owner = text(&m["descOwner"]).map(str::to_owned);
        metadata.desc_owner_username = text(&m["descOwnerUsername"]).map(str::to_owned);
        metadata.participants = m["participants"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| baileys_rs::groups::Participant {
                id: text(&p["id"]).map(str::to_owned),
                phone_number: None,
                lid: text(&p["lid"]).map(str::to_owned),
                username: text(&p["username"]).map(str::to_owned),
                admin: None,
                ..Default::default()
            })
            .collect();
        let got: Vec<Value> = username::group_metadata_usernames(&metadata)
            .iter()
            .map(update_json)
            .collect();
        assert_eq!(got, strip(&case["expected"]));
    }
}

#[test]
fn learning_usernames_matches_upstream() {
    let mut known = Known::default();
    for call in fixture()["learning"].as_array().unwrap() {
        let updates = call["updates"].as_array().unwrap().iter().map(|u| Update {
            id: text(&u["id"]).map(str::to_owned),
            username: match &u["username"] {
                Value::Null => Some(None),
                Value::String(s) if s == "(undefined)" => None,
                Value::String(s) => Some(Some(s.clone())),
                other => panic!("{other}"),
            },
        });
        let contacts = known.learn(updates, |jid| jid.ends_with("@broadcast"));
        let events: Vec<Value> = if contacts.is_empty() {
            vec![]
        } else {
            vec![
                json!({"event": "contacts.update", "data": serde_json::to_value(&contacts).unwrap()}),
            ]
        };
        assert_eq!(Value::Array(events), call["events"], "{}", call["updates"]);
    }
}
