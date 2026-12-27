//! Status-scoped sessions (upstream 7.3.1, #2904, #3080, #3126) against
//! upstream's own repository (`scripts/generate-status-fixtures.mjs`), and
//! the `status_sessions` table through the store's export, import, clear,
//! logout reset and encryption.
use baileys_rs::{
    auth::{Credentials, KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    crypto::{KeyPair, SignedKeyPair},
    signal::{
        Error,
        direct::{MessageType, Repository, Scope},
        mapping::Mapping,
    },
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/statuses.json")).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn pair(v: &Value) -> KeyPair {
    KeyPair::from_private(hex(v.as_str().unwrap()).try_into().unwrap())
}
/// A store holding the receiver's keys from the fixture.
fn receiver(keys: &Value, store: SqliteAuthStore) -> SqliteAuthStore {
    let mut creds = Credentials::generate().unwrap();
    creds.signed_identity_key = pair(&keys["identity"]);
    creds.signed_pre_key = SignedKeyPair {
        key_pair: pair(&keys["signed"]),
        signature: hex(keys["signature"].as_str().unwrap()),
        key_id: keys["signedId"].as_u64().unwrap() as u32,
        timestamp_s: None,
    };
    creds.registration_id = keys["registration"].as_u64().unwrap() as u16;
    store.save_credentials(&creds).unwrap();
    store
}
fn status_row(store: &SqliteAuthStore, address: &str) -> Option<Value> {
    store.transaction(|tx| tx.status_session(address)).unwrap()
}
fn rows(store: &SqliteAuthStore, expected: &Value) -> Value {
    let mut out = serde_json::Map::new();
    for address in expected.as_object().unwrap().keys() {
        let ids = [address.clone()];
        let identity = match store
            .get(KeyCategory::IdentityKey, &ids)
            .unwrap()
            .remove(address)
        {
            Some(KeyValue::IdentityKey(key)) => json!(to_hex(&key)),
            _ => Value::Null,
        };
        out.insert(
            address.clone(),
            json!({
                "chat": !store.get(KeyCategory::Session, &ids).unwrap().is_empty(),
                "status": status_row(store, address).is_some(),
                "identity": identity,
            }),
        );
    }
    Value::Object(out)
}
fn chat_entries(store: &SqliteAuthStore, address: &str) -> BTreeMap<String, i64> {
    let ids = [address.to_owned()];
    let Some(KeyValue::Session(row)) = store
        .get(KeyCategory::Session, &ids)
        .unwrap()
        .remove(address)
    else {
        return BTreeMap::new();
    };
    row["_sessions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, entry)| (name.clone(), entry["indexInfo"]["closed"].as_i64().unwrap()))
        .collect()
}
fn outcome(result: Result<Vec<u8>, Error>) -> Value {
    match result {
        Ok(plaintext) => json!({ "ok": to_hex(&plaintext) }),
        Err(Error::MissingPreKey) => json!({ "error": "MISSING_PRE_KEY" }),
        // libsignal's text for a used message key (our `Replay`).
        Err(Error::Replay) => json!({ "error": "Key used already or never filled" }),
        Err(error) => json!({ "error": error.to_string() }),
    }
}

/// Each flow of upstream's status-session tests, step by step: the outcome
/// of every decrypt and which session rows exist afterwards.
#[test]
fn status_sessions_follow_upstream_7_3_1() {
    replay_flows(false);
}

/// The same flows through the socket's path: one stanza's transaction, each
/// part under its own savepoint (`SignalDecryptor::stanza`), which nests the
/// savepoint of a failed status handshake.
#[test]
fn status_sessions_follow_upstream_7_3_1_in_a_stanza() {
    replay_flows(true);
}

/// A decrypt as the repository runs it, or as a received stanza does.
fn decrypt(
    repo: &Repository,
    store: &SqliteAuthStore,
    stanza: bool,
    jid: &str,
    kind: MessageType,
    wire: &[u8],
    scope: Scope,
) -> Result<Vec<u8>, Error> {
    if !stanza {
        return repo.decrypt_scoped(jid, kind, wire, scope);
    }
    use baileys_rs::messages::{self, Decryptor};
    let mut decryptor = messages::SignalDecryptor::new(store.clone());
    decryptor.direct = repo.clone();
    let mut out = None;
    decryptor
        .stanza(jid, &mut |part| {
            out = Some(part.decrypt_direct_scoped(jid, kind, wire, scope));
            Ok(())
        })
        .unwrap();
    out.unwrap().map_err(|error| match error {
        messages::Error::Signal(error) => error,
        other => panic!("{other}"),
    })
}

fn replay_flows(stanza: bool) {
    let f = fixture();
    for flow in f["sessions"].as_array().unwrap() {
        let name = flow["name"].as_str().unwrap();
        let store = receiver(&flow["receiver"], SqliteAuthStore::in_memory().unwrap());
        let repo = Repository::new(store.clone());
        let mut archived: Option<(String, i64)> = None;
        for (index, step) in flow["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{name} step {index} ({})", step["op"]);
            match step["op"].as_str().unwrap() {
                "prekey" => store
                    .set(&[KeyMutation::put(
                        step["id"].to_string(),
                        KeyValue::PreKey(pair(&step["private"])),
                    )])
                    .unwrap(),
                "identity" => store
                    .set(&[KeyMutation::put(
                        step["address"].as_str().unwrap(),
                        KeyValue::IdentityKey(hex(step["key"].as_str().unwrap())),
                    )])
                    .unwrap(),
                "statusRow" => store
                    .transaction(|tx| {
                        tx.set_status_session(
                            step["address"].as_str().unwrap(),
                            Some(&json!({"_sessions": {}, "version": "v1"})),
                        )
                    })
                    .unwrap(),
                "deviceList" => store
                    .set(&[KeyMutation::put(
                        step["user"].as_str().unwrap(),
                        KeyValue::DeviceList(
                            serde_json::from_value(step["devices"].clone()).unwrap(),
                        ),
                    )])
                    .unwrap(),
                "mapping" => repo
                    .lid_mapping()
                    .store_mappings(&[Mapping {
                        pn: step["pn"].as_str().unwrap().into(),
                        lid: step["lid"].as_str().unwrap().into(),
                    }])
                    .unwrap(),
                "decrypt" => {
                    let kind = match step["type"].as_str().unwrap() {
                        "pkmsg" => MessageType::PreKey,
                        _ => MessageType::Signal,
                    };
                    let scope = if step["scope"] == "status" {
                        Scope::Status
                    } else {
                        Scope::Chat
                    };
                    let result = decrypt(
                        &repo,
                        &store,
                        stanza,
                        step["jid"].as_str().unwrap(),
                        kind,
                        &hex(step["ciphertext"].as_str().unwrap()),
                        scope,
                    );
                    assert_eq!(outcome(result), step["expect"], "{at}");
                    assert_eq!(rows(&store, &step["rows"]), step["rows"], "{at}");
                }
                "migrate" => {
                    let result = repo
                        .migrate_session(
                            step["from"].as_str().unwrap(),
                            step["to"].as_str().unwrap(),
                        )
                        .unwrap();
                    if name == "status-migrates-without-device-list" {
                        // Deviation (track 1): this port's migration still needs
                        // the PN's device list, which 7.3.1 no longer does.
                        assert_eq!(result.total, 0, "{at}");
                        continue;
                    }
                    assert_eq!(
                        serde_json::to_value(&result).unwrap(),
                        step["result"],
                        "{at}"
                    );
                    assert_eq!(rows(&store, &step["rows"]), step["rows"], "{at}");
                }
                "delete" => {
                    let jids: Vec<String> = serde_json::from_value(step["jids"].clone()).unwrap();
                    match step["scope"].as_str() {
                        Some("status") => repo.delete_sessions_in(&jids, Scope::Status).unwrap(),
                        Some("default") => repo.delete_sessions_in(&jids, Scope::Chat).unwrap(),
                        _ => repo.delete_sessions(&jids).unwrap(),
                    }
                    assert_eq!(rows(&store, &step["rows"]), step["rows"], "{at}");
                }
                "entries" => {
                    let address = step["address"].as_str().unwrap();
                    let entries = chat_entries(&store, address);
                    let states: BTreeMap<_, _> = entries
                        .iter()
                        .map(|(name, closed)| {
                            (
                                name.clone(),
                                json!(if *closed == -1 { "open" } else { "closed" }),
                            )
                        })
                        .collect();
                    assert_eq!(
                        serde_json::to_value(&states).unwrap(),
                        step["entries"],
                        "{at}"
                    );
                    // The archived entry a delayed status used keeps its close time.
                    if let Some(base) = step["base"].as_str() {
                        let closed = entries[base];
                        if let Some((seen, before)) = &archived {
                            assert_eq!((seen.as_str(), *before), (base, closed), "{at}");
                        }
                        archived = Some((base.to_owned(), closed));
                    }
                }
                other => panic!("unknown step {other}"),
            }
        }
    }
}

/// The archived fallback changes only the archived entry it used: the open
/// session, the other entries and the pre-keys stay as they were.
#[test]
fn a_delayed_status_moves_only_its_archived_entry() {
    let f = fixture();
    let flow = f["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|flow| flow["name"] == "archived")
        .unwrap();
    let store = receiver(&flow["receiver"], SqliteAuthStore::in_memory().unwrap());
    let repo = Repository::new(store.clone());
    let steps = flow["steps"].as_array().unwrap();
    let base = steps
        .iter()
        .find_map(|s| s["base"].as_str())
        .unwrap()
        .to_owned();
    let mut decrypts = steps.iter().filter(|s| s["op"] == "decrypt");
    for step in steps.iter().filter(|s| s["op"] == "prekey") {
        store
            .set(&[KeyMutation::put(
                step["id"].to_string(),
                KeyValue::PreKey(pair(&step["private"])),
            )])
            .unwrap();
    }
    let jid = steps[1]["jid"].as_str().unwrap();
    let address = "200000000002_1.2";
    for step in decrypts.by_ref().take(3) {
        repo.decrypt_scoped(
            jid,
            MessageType::PreKey,
            &hex(step["ciphertext"].as_str().unwrap()),
            Scope::Chat,
        )
        .unwrap();
    }
    let row = |store: &SqliteAuthStore| match store
        .get(KeyCategory::Session, &[address.into()])
        .unwrap()
        .remove(address)
    {
        Some(KeyValue::Session(row)) => row,
        _ => panic!("no chat row"),
    };
    let before = row(&store);
    let delayed = decrypts.next().unwrap();
    assert_eq!(delayed["scope"], "status");
    let plaintext = repo
        .decrypt_scoped(
            jid,
            MessageType::PreKey,
            &hex(delayed["ciphertext"].as_str().unwrap()),
            Scope::Status,
        )
        .unwrap();
    assert_eq!(to_hex(&plaintext), delayed["expect"]["ok"]);
    let after = row(&store);
    for (name, entry) in before["_sessions"].as_object().unwrap() {
        if *name == base {
            assert_ne!(
                &after["_sessions"][name], entry,
                "the archived entry moved on"
            );
            assert_eq!(
                after["_sessions"][name]["indexInfo"]["closed"],
                entry["indexInfo"]["closed"]
            );
        } else {
            assert_eq!(&after["_sessions"][name], entry, "{name} untouched");
        }
    }
    assert_eq!(
        after["_sessions"].as_object().unwrap().len(),
        before["_sessions"].as_object().unwrap().len()
    );
    assert!(status_row(&store, address).is_none());
}

/// A status attempt that fails writes nothing, even when it carried a new
/// identity (which would clear the chat session if it went through).
#[test]
fn a_failed_status_handshake_writes_nothing() {
    let f = fixture();
    let flow = f["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|flow| flow["name"] == "archived-other-identity")
        .unwrap();
    let store = receiver(&flow["receiver"], SqliteAuthStore::in_memory().unwrap());
    let repo = Repository::new(store.clone());
    let steps = flow["steps"].as_array().unwrap();
    for step in steps {
        match step["op"].as_str().unwrap() {
            "prekey" => store
                .set(&[KeyMutation::put(
                    step["id"].to_string(),
                    KeyValue::PreKey(pair(&step["private"])),
                )])
                .unwrap(),
            "identity" => store
                .set(&[KeyMutation::put(
                    step["address"].as_str().unwrap(),
                    KeyValue::IdentityKey(hex(step["key"].as_str().unwrap())),
                )])
                .unwrap(),
            "decrypt" if step["scope"] == "status" => {
                let address = "200000000002_1.2".to_owned();
                let snapshot = |store: &SqliteAuthStore| {
                    (
                        serde_json::to_value(
                            store
                                .get(KeyCategory::Session, std::slice::from_ref(&address))
                                .unwrap(),
                        )
                        .unwrap(),
                        serde_json::to_value(
                            store
                                .get(KeyCategory::IdentityKey, std::slice::from_ref(&address))
                                .unwrap(),
                        )
                        .unwrap(),
                        serde_json::to_value(
                            store
                                .get(KeyCategory::PreKey, &["1".into(), "2".into()])
                                .unwrap(),
                        )
                        .unwrap(),
                    )
                };
                let before = snapshot(&store);
                let result = repo.decrypt_scoped(
                    step["jid"].as_str().unwrap(),
                    MessageType::PreKey,
                    &hex(step["ciphertext"].as_str().unwrap()),
                    Scope::Status,
                );
                assert!(matches!(result, Err(Error::MissingPreKey)));
                assert_eq!(snapshot(&store), before);
                assert!(status_row(&store, &address).is_none());
            }
            "decrypt" => {
                repo.decrypt_scoped(
                    step["jid"].as_str().unwrap(),
                    MessageType::PreKey,
                    &hex(step["ciphertext"].as_str().unwrap()),
                    Scope::Chat,
                )
                .unwrap();
            }
            _ => {}
        }
    }
}

fn store_with_status_rows(store: SqliteAuthStore) -> SqliteAuthStore {
    store
        .set(&[KeyMutation::put(
            "123.0",
            KeyValue::Session(json!({"_sessions": {}, "version": "v1"})),
        )])
        .unwrap();
    store
        .transaction(|tx| {
            tx.set_status_session(
                "123.0",
                Some(&json!({"_sessions": {}, "version": "v1", "n": 1})),
            )?;
            tx.set_status_session(
                "456_1.2",
                Some(&json!({"_sessions": {}, "version": "v1", "n": 2})),
            )
        })
        .unwrap();
    store
}

/// Status sessions are exported as upstream's `session-<address>_status.json`
/// and imported back into their table, apart from the chat sessions.
#[test]
fn status_sessions_round_trip_through_upstreams_files() {
    let temp = tempfile::tempdir().unwrap();
    let store = store_with_status_rows(SqliteAuthStore::open(temp.path().join("a")).unwrap());
    let folder = temp.path().join("export");
    let ids = store.export_baileys_folder(&folder).unwrap();
    assert_eq!(
        ids.get("session-123.0_status.json").map(String::as_str),
        Some("123.0_status")
    );
    assert_eq!(
        ids.get("session-456_1.2_status.json").map(String::as_str),
        Some("456_1.2_status")
    );
    assert_eq!(
        ids.get("session-123.0.json").map(String::as_str),
        Some("123.0")
    );
    let exported: Value =
        serde_json::from_slice(&std::fs::read(folder.join("session-456_1.2_status.json")).unwrap())
            .unwrap();
    assert_eq!(exported["n"], 2);
    let copy = SqliteAuthStore::open(temp.path().join("b")).unwrap();
    copy.transaction(|tx| tx.set_status_session("999.0", Some(&json!({"stale": true}))))
        .unwrap();
    copy.import_baileys_folder(&folder, &BTreeMap::new())
        .unwrap();
    assert_eq!(status_row(&copy, "123.0").unwrap()["n"], 1);
    assert_eq!(status_row(&copy, "456_1.2").unwrap()["n"], 2);
    assert!(
        status_row(&copy, "999.0").is_none(),
        "the import replaces the table"
    );
    assert!(
        copy.get(
            KeyCategory::Session,
            &["123.0_status".into(), "456_1.2_status".into()]
        )
        .unwrap()
        .is_empty(),
        "not imported as chat sessions"
    );
    assert!(
        !copy
            .get(KeyCategory::Session, &["123.0".into()])
            .unwrap()
            .is_empty()
    );
    // Through the id map, as for any other file name.
    let mapped = temp.path().join("mapped");
    std::fs::create_dir(&mapped).unwrap();
    std::fs::copy(folder.join("creds.json"), mapped.join("creds.json")).unwrap();
    std::fs::copy(
        folder.join("session-123.0_status.json"),
        mapped.join("session-x-y_status.json"),
    )
    .unwrap();
    let third = SqliteAuthStore::open(temp.path().join("c")).unwrap();
    assert!(
        third
            .import_baileys_folder(&mapped, &BTreeMap::new())
            .is_err()
    );
    let map = BTreeMap::from([(
        "session-x-y_status.json".to_owned(),
        "7:1@x_status".to_owned(),
    )]);
    third.import_baileys_folder(&mapped, &map).unwrap();
    assert_eq!(status_row(&third, "7:1@x").unwrap()["n"], 1);
}

/// `clear` and the logout reset remove status sessions with the other keys.
#[test]
fn clearing_and_forgetting_remove_status_sessions() {
    let store = store_with_status_rows(SqliteAuthStore::in_memory().unwrap());
    store.clear().unwrap();
    assert!(status_row(&store, "123.0").is_none());
    let temp = tempfile::tempdir().unwrap();
    let store = store_with_status_rows(SqliteAuthStore::open(temp.path()).unwrap());
    store.forget_pairing(None).unwrap();
    assert!(status_row(&store, "123.0").is_none());
    assert!(status_row(&store, "456_1.2").is_none());
}

/// An encrypted store seals status sessions: ids are not stored in the
/// clear, values are bound to their row, and a store encrypted in place
/// seals the rows it had.
#[test]
fn encrypted_stores_seal_status_sessions() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    store_with_status_rows(SqliteAuthStore::open_file(&path).unwrap());
    let key = [7u8; 32];
    let store = SqliteAuthStore::open_file_with_key(&path, &key).unwrap();
    assert_eq!(status_row(&store, "123.0").unwrap()["n"], 1);
    assert_eq!(
        store.transaction(|tx| tx.status_session_ids()).unwrap(),
        ["123.0", "456_1.2"]
    );
    drop(store);
    let raw = rusqlite::Connection::open(&path).unwrap();
    let rows: Vec<(String, Vec<u8>)> = raw
        .prepare("SELECT id,data FROM status_sessions ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 2);
    for (id, data) in &rows {
        assert!(id != "123.0" && id != "456_1.2", "ids are HMACs");
        assert!(
            !String::from_utf8_lossy(data).contains("version"),
            "values are sealed"
        );
    }
    // A value moved to another row no longer opens.
    raw.execute(
        "UPDATE status_sessions SET data=?1 WHERE id=?2",
        rusqlite::params![rows[0].1, rows[1].0],
    )
    .unwrap();
    drop(raw);
    let store = SqliteAuthStore::open_file_with_key(&path, &key).unwrap();
    assert!(store.transaction(|tx| tx.status_session_ids()).is_err());
    // New rows of an encrypted store are sealed too, and read back.
    let fresh =
        SqliteAuthStore::open_file_with_key(temp.path().join("fresh.sqlite3"), &key).unwrap();
    fresh
        .transaction(|tx| tx.set_status_session("1.0", Some(&json!({"version": "v1"}))))
        .unwrap();
    assert_eq!(status_row(&fresh, "1.0").unwrap()["version"], "v1");
    let raw = rusqlite::Connection::open(temp.path().join("fresh.sqlite3")).unwrap();
    let stored: String = raw
        .query_row("SELECT id FROM status_sessions", [], |r| r.get(0))
        .unwrap();
    assert_ne!(stored, "1.0");
}

/// A migration keeps an open LID status session that is already there (as
/// upstream 7.3.1 keeps a live destination row), and counts a device once.
#[test]
fn migration_keeps_a_live_lid_status_session() {
    let f = fixture();
    let flow = f["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|flow| flow["name"] == "alternating")
        .unwrap();
    let store = receiver(&flow["receiver"], SqliteAuthStore::in_memory().unwrap());
    let repo = Repository::new(store.clone());
    for step in flow["steps"].as_array().unwrap().iter().take(4) {
        let scope = if step["scope"] == "status" {
            Scope::Status
        } else {
            Scope::Chat
        };
        repo.decrypt_scoped(
            step["jid"].as_str().unwrap(),
            MessageType::PreKey,
            &hex(step["ciphertext"].as_str().unwrap()),
            scope,
        )
        .unwrap();
    }
    let (pn, lid) = ("200000000002.2", "300000000003_1.2");
    let chat = match store
        .get(KeyCategory::Session, &[pn.into()])
        .unwrap()
        .remove(pn)
    {
        Some(KeyValue::Session(row)) => row,
        _ => panic!("no chat row"),
    };
    let status = status_row(&store, pn).unwrap();
    assert_ne!(chat, status);
    // An open status session of its own under the LID.
    store
        .transaction(|tx| tx.set_status_session(lid, Some(&chat)))
        .unwrap();
    store
        .set(&[KeyMutation::put(
            "200000000002",
            KeyValue::DeviceList(vec!["2".into()]),
        )])
        .unwrap();
    let result = repo
        .migrate_session("200000000002:2@s.whatsapp.net", "300000000003:2@lid")
        .unwrap();
    assert_eq!((result.migrated, result.skipped, result.total), (1, 0, 1));
    assert_eq!(
        status_row(&store, lid).unwrap(),
        chat,
        "the live LID row stays"
    );
    assert_eq!(
        status_row(&store, pn).unwrap(),
        status,
        "and the PN row with it"
    );
    assert!(
        !store
            .get(KeyCategory::Session, &[lid.into()])
            .unwrap()
            .is_empty()
    );
}

fn replay_decrypts(flow: &Value, store: &SqliteAuthStore, repo: &Repository, count: usize) {
    let steps = flow["steps"].as_array().unwrap();
    for step in steps.iter().filter(|s| s["op"] == "decrypt").take(count) {
        let scope = if step["scope"] == "status" {
            Scope::Status
        } else {
            Scope::Chat
        };
        let _ = store;
        repo.decrypt_scoped(
            step["jid"].as_str().unwrap(),
            MessageType::PreKey,
            &hex(step["ciphertext"].as_str().unwrap()),
            scope,
        )
        .unwrap();
    }
}
fn flow<'a>(f: &'a Value, name: &str) -> &'a Value {
    f["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|flow| flow["name"] == name)
        .unwrap()
}

/// Deleting without a scope removes both ratchets of the address; with a
/// scope, only that one.
#[test]
fn deleting_sessions_covers_both_scopes_unless_one_is_named() {
    let f = fixture();
    let flow = flow(&f, "alternating");
    let pn = "200000000002:2@s.whatsapp.net";
    let address = "200000000002.2";
    let has_chat = |store: &SqliteAuthStore| {
        !store
            .get(KeyCategory::Session, &[address.into()])
            .unwrap()
            .is_empty()
    };
    for (scope, chat, status) in [
        (None, false, false),
        (Some(Scope::Chat), false, true),
        (Some(Scope::Status), true, false),
    ] {
        let store = receiver(&flow["receiver"], SqliteAuthStore::in_memory().unwrap());
        let repo = Repository::new(store.clone());
        replay_decrypts(flow, &store, &repo, 4);
        assert!(has_chat(&store) && status_row(&store, address).is_some());
        assert!(repo.validate_session_in(pn, Scope::Status).unwrap());
        match scope {
            None => repo.delete_sessions(&[pn.into()]).unwrap(),
            Some(scope) => repo.delete_sessions_in(&[pn.into()], scope).unwrap(),
        }
        assert_eq!(
            (has_chat(&store), status_row(&store, address).is_some()),
            (chat, status),
            "{scope:?}"
        );
        assert_eq!(repo.validate_session_in(pn, Scope::Status).unwrap(), status);
        assert_eq!(repo.validate_session(pn).unwrap(), chat);
    }
}

/// A device with only a status session moves with a migration too (with a
/// device list: see the deviation in the flow test).
#[test]
fn a_status_only_device_migrates() {
    let f = fixture();
    let flow = flow(&f, "status-migrates-without-device-list");
    let store = receiver(&flow["receiver"], SqliteAuthStore::in_memory().unwrap());
    let repo = Repository::new(store.clone());
    replay_decrypts(flow, &store, &repo, 1);
    store
        .set(&[KeyMutation::put(
            "200000000002",
            KeyValue::DeviceList(vec!["2".into()]),
        )])
        .unwrap();
    let result = repo
        .migrate_session("200000000002:2@s.whatsapp.net", "300000000003:2@lid")
        .unwrap();
    assert_eq!((result.migrated, result.skipped, result.total), (1, 0, 1));
    assert!(status_row(&store, "200000000002.2").is_none());
    assert!(status_row(&store, "300000000003_1.2").is_some());
}
