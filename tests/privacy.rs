use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    privacy::{self, Repository},
    signal::mapping::{Mapping, Store},
};
use serde_json::{Value, json};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/privacy.json")).unwrap()
}
fn entries(store: &SqliteAuthStore, ids: &[String]) -> Value {
    let data = store.get(KeyCategory::Tctoken, ids).unwrap();
    let mut out = serde_json::Map::new();
    for (jid, entry) in data {
        if let KeyValue::Tctoken(entry) = entry {
            out.insert(jid, serde_json::to_value(entry).unwrap());
        }
    }
    Value::Object(out)
}
#[test]
fn upstream_expiry_and_issuance_boundaries() {
    let f = fixture();
    let now = f["now"].as_u64().unwrap();
    for case in f["expiry"].as_array().unwrap() {
        let t: Option<TokenTimestamp> = serde_json::from_value(case["timestamp"].clone()).unwrap();
        assert_eq!(
            privacy::is_expired(t.as_ref(), now),
            case["expired"].as_bool().unwrap(),
            "{case}"
        );
    }
    for case in f["issue"].as_array().unwrap() {
        assert_eq!(
            privacy::should_issue(case["sender"].as_u64(), now),
            case["issue"].as_bool().unwrap(),
            "{case}"
        );
    }
}
#[test]
fn upstream_storage_preserves_metadata_and_rejects_stale_tokens() {
    for case in fixture()["cases"].as_array().unwrap() {
        let store = SqliteAuthStore::in_memory().unwrap();
        let mappings = Store::new(store.clone());
        mappings
            .store_mappings(&[Mapping {
                pn: "100@s.whatsapp.net".into(),
                lid: "900@lid".into(),
            }])
            .unwrap();
        for (jid, entry) in case["initial"].as_object().unwrap() {
            store
                .set(&[KeyMutation::put(
                    jid,
                    KeyValue::Tctoken(serde_json::from_value(entry.clone()).unwrap()),
                )])
                .unwrap();
        }
        let tokens = case["incoming"]
            .as_array()
            .unwrap()
            .iter()
            .map(|attrs| {
                let mut node = BinaryNode::new("token")
                    .attr("type", "trusted_contact")
                    .with_content(NodeContent::Bytes(vec![1, 2, 3]));
                for (k, v) in attrs.as_object().unwrap() {
                    node = node.attr(k, v.as_str().unwrap());
                }
                node
            })
            .collect();
        let iq = BinaryNode::new("iq").with_content(NodeContent::Children(vec![
            BinaryNode::new("tokens").with_content(NodeContent::Children(tokens)),
        ]));
        let repo = Repository::with_mappings(store.clone(), mappings);
        assert_eq!(
            serde_json::to_value(
                repo.store_from_iq(&iq, case["fallback"].as_str().unwrap())
                    .unwrap()
            )
            .unwrap(),
            case["stored"],
            "{}",
            case["name"]
        );
        let ids = [
            "900@lid",
            "200@s.whatsapp.net",
            "0@s.whatsapp.net",
            "13135551234@s.whatsapp.net",
            "13165550012@s.whatsapp.net",
            "123@bot",
            "123@g.us",
        ]
        .map(str::to_owned);
        assert_eq!(entries(&store, &ids), case["expected"], "{}", case["name"]);
    }
}
#[test]
fn cleanup_and_index_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1700000000;
    let store = SqliteAuthStore::open(dir.path()).unwrap();
    let repo = Repository::new(store.clone());
    for (jid, timestamp, sender) in [
        ("old@lid", 0, Some(now)),
        ("dead@lid", 0, None),
        ("fresh@lid", now, Some(0)),
    ] {
        store
            .set(&[KeyMutation::put(
                jid,
                KeyValue::Tctoken(TcToken {
                    token: vec![1],
                    timestamp: Some(timestamp.into()),
                    sender_timestamp: sender,
                    extra: Default::default(),
                }),
            )])
            .unwrap();
        repo.mark_issued(jid, sender.unwrap_or(0)).unwrap();
    }
    let base = vec![BinaryNode::new("base")];
    assert_eq!(repo.build_content("old@lid", base.clone(), now), base);
    assert_eq!(
        entries(&store, &["old@lid".into()])["old@lid"],
        json!({"token":{"type":"Buffer","data":""},"senderTimestamp":now})
    );
    let content = repo.build_content("fresh@lid", vec![], now);
    assert_eq!(content[0].attrs["t"], now.to_string());
    let result = repo.prune(&["missing@lid".into()], now).unwrap();
    assert_eq!(
        result,
        privacy::Pruned {
            mutated: 2,
            remaining: 2
        }
    );
    drop(repo);
    drop(store);
    let repo = Repository::new(SqliteAuthStore::open(dir.path()).unwrap());
    assert_eq!(repo.read_index().unwrap(), ["old@lid", "fresh@lid"]);
    let query = privacy::issuance_query(&["100:7@c.us".into()], now);
    assert_eq!(
        query.child("tokens").unwrap().child("token").unwrap().attrs["jid"],
        "100@s.whatsapp.net"
    );
}

#[test]
fn failed_index_write_rolls_back_sender_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(dir.path()).unwrap();
    let connection = rusqlite::Connection::open(store.path().unwrap()).unwrap();
    connection.execute_batch("CREATE TRIGGER reject_token_index BEFORE INSERT ON signal_keys WHEN NEW.category='tctoken' AND NEW.id='__index' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END;").unwrap();
    let repo = Repository::new(store.clone());
    assert!(repo.mark_issued("100@lid", 1700000000).is_err());
    assert_eq!(
        entries(&store, &["100@lid".into(), "__index".into()]),
        json!({})
    );
    connection
        .execute_batch("DROP TRIGGER reject_token_index")
        .unwrap();
    repo.mark_issued("100@lid", 1700000000).unwrap();
    assert_eq!(repo.read_index().unwrap(), ["100@lid"]);
}

#[test]
fn relay_suppresses_expired_token_when_cleanup_write_fails() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(dir.path()).unwrap();
    store
        .set(&[KeyMutation::put(
            "100@lid",
            KeyValue::Tctoken(TcToken {
                token: vec![1],
                timestamp: Some(0u64.into()),
                sender_timestamp: Some(1700000000),
                extra: Default::default(),
            }),
        )])
        .unwrap();
    let connection = rusqlite::Connection::open(store.path().unwrap()).unwrap();
    connection.execute_batch("CREATE TRIGGER reject_cleanup BEFORE INSERT ON signal_keys WHEN NEW.category='tctoken' AND NEW.id='100@lid' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END;").unwrap();
    let repo = Repository::new(store.clone());
    assert!(repo.relay_token("100@lid", 1700000000).unwrap().is_none());
    assert_eq!(
        entries(&store, &["100@lid".into()])["100@lid"]["token"]["data"],
        "AQ=="
    );
    connection
        .execute_batch("DROP TRIGGER reject_cleanup")
        .unwrap();
    assert!(repo.relay_token("100@lid", 1700000000).unwrap().is_none());
    assert_eq!(
        entries(&store, &["100@lid".into()])["100@lid"],
        json!({"token":{"type":"Buffer","data":""},"senderTimestamp":1700000000})
    );
}
/// Upstream master #2438 (`messages-send.ts:2843-2860`): the `<cstoken>` is
/// HMAC-SHA256 of the normalised LID, keyed with `nctSalt` (upstream's
/// `hmacSign`, Node's `createHmac('sha256', salt).update(lid)`).
#[test]
fn cstoken_is_the_salted_hmac_of_a_regular_lid_other_than_ours() {
    use baileys_rs::privacy::cstoken;
    let salt = [1u8, 2, 3, 4];
    let me = "100:1@s.whatsapp.net";
    let lid = Some("900:1@lid");
    let hex = "59784046cb3ed39c3297210fbdf3dbc70ddee0b055719d837d63faba4619411b";
    let expected: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    let ok = |dest: &str, storage: &str| cstoken(true, Some(&salt), dest, storage, me, lid);
    assert_eq!(ok("922@lid", "922@lid"), Some(expected.clone()));
    // The token names the normalised LID, the destination may be the number.
    assert_eq!(ok("15573@s.whatsapp.net", "922:3@lid"), Some(expected));
    // Off, no salt, an empty salt or no LID of ours: none.
    assert_eq!(
        cstoken(false, Some(&salt), "922@lid", "922@lid", me, lid),
        None
    );
    assert_eq!(cstoken(true, None, "922@lid", "922@lid", me, lid), None);
    assert_eq!(
        cstoken(true, Some(&[]), "922@lid", "922@lid", me, lid),
        None
    );
    assert_eq!(
        cstoken(true, Some(&salt), "922@lid", "922@lid", me, None),
        None
    );
    assert_eq!(
        cstoken(true, Some(&salt), "922@lid", "922@lid", me, Some("")),
        None
    );
    // Kept under a number (no LID known), or a hosted LID: none.
    assert_eq!(ok("15573@s.whatsapp.net", "15573@s.whatsapp.net"), None);
    assert_eq!(ok("922@hosted.lid", "922@hosted.lid"), None);
    // Not regular users: a bot number, Meta AI, the PSA account.
    assert_eq!(ok("13135550002@s.whatsapp.net", "922@lid"), None);
    assert_eq!(ok("867051314767696@bot", "922@lid"), None);
    assert_eq!(ok("0@s.whatsapp.net", "922@lid"), None);
    assert_eq!(ok("922@lid", "165332417282214@lid"), None);
    // Ourselves, by number or by LID.
    assert_eq!(ok("100@s.whatsapp.net", "922@lid"), None);
    assert_eq!(ok("922@lid", "900@lid"), None);
    assert_eq!(ok("900:2@lid", "922@lid"), None);
}
/// Upstream master #2438: the salt of the `nct_salt_sync` action is saved, a
/// removed one cleared, an empty one ignored (`chat-utils.ts:1134-1142`); a
/// history chunk's salt is kept when not empty (`process-message.ts:933`).
#[test]
fn nct_salt_comes_from_app_state_and_history() {
    use baileys_rs::{
        app_state::{ActionContext, ActionEvent, ChatMutation, process_action},
        auth::NctSalt,
        proto,
    };
    let mutation =
        |operation: proto::syncd_mutation::SyncdOperation, salt: Option<Vec<u8>>| ChatMutation {
            sync_action: proto::SyncActionData {
                value: Some(proto::SyncActionValue {
                    nct_salt_sync_action: Some(Box::new(
                        proto::sync_action_value::NctSaltSyncAction { salt },
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            },
            index: json!(["nct_salt_sync"]),
            operation: operation as i32,
        };
    let run = |m: &ChatMutation| {
        process_action(
            m,
            &mut ActionContext {
                me: None,
                initial_sync: false,
                account_settings: None,
            },
        )
        .unwrap()
    };
    use proto::syncd_mutation::SyncdOperation::{Remove, Set};
    assert_eq!(
        run(&mutation(Set, Some(vec![7, 7]))),
        [ActionEvent::NctSalt(Some(NctSalt(vec![7, 7])))]
    );
    assert_eq!(run(&mutation(Set, Some(vec![]))), []);
    assert_eq!(run(&mutation(Set, None)), []);
    assert_eq!(
        run(&mutation(Remove, Some(vec![7]))),
        [ActionEvent::NctSalt(None)]
    );
    // Key material: no bytes in Debug.
    assert_eq!(format!("{:?}", NctSalt(vec![7, 7])), "NctSalt(..)");
    for (salt, expected) in [
        (Some(vec![5, 6]), Some(NctSalt(vec![5, 6]))),
        (Some(vec![]), None),
        (None, None),
    ] {
        let mut history = proto::HistorySync {
            sync_type: 1,
            nct_salt: salt,
            ..Default::default()
        };
        assert_eq!(
            baileys_rs::history::process(&mut history).unwrap().nct_salt,
            expected
        );
    }
}
/// `nctSalt` is kept in the credentials as upstream's BufferJSON, and an older
/// store without it loads.
#[test]
fn nct_salt_round_trips_in_the_credentials() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    assert_eq!(creds.nct_salt, None);
    creds.nct_salt = Some(vec![1, 2, 3]);
    let value = serde_json::to_value(&creds).unwrap();
    assert_eq!(value["nctSalt"], json!({"type": "Buffer", "data": "AQID"}));
    store.save_credentials(&creds).unwrap();
    assert_eq!(
        store.load_credentials().unwrap().nct_salt,
        Some(vec![1, 2, 3])
    );
    assert!(!format!("{creds:?}").contains("nct"));
}
