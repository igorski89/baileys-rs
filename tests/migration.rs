//! PN-to-LID session migration against upstream 7.3.1's own `migrateSession`
//! (`scripts/generate-migration-fixtures.mjs`, `tests/fixtures/migration.json`).
use baileys_rs::{
    auth::{KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    signal::direct::Repository,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn fixtures() -> Value {
    serde_json::from_str(include_str!("fixtures/migration.json")).unwrap()
}
/// Upstream keeps a status session as the `session` row `<address>_status`;
/// here it is a row of the status table.
fn put(store: &SqliteAuthStore, category: &str, id: &str, value: &Value) {
    if category == "session"
        && let Some(address) = id.strip_suffix("_status")
    {
        store
            .transaction(|tx| tx.set_status_session(address, Some(value)))
            .unwrap();
        return;
    }
    let value = match category {
        "session" => KeyValue::Session(value.clone()),
        "device-list" => KeyValue::DeviceList(serde_json::from_value(value.clone()).unwrap()),
        "identity-key" => KeyValue::IdentityKey(serde_json::from_value(value.clone()).unwrap()),
        _ => panic!("unknown fixture category {category}"),
    };
    store.set(&[KeyMutation::put(id, value)]).unwrap();
}
fn put_data(store: &SqliteAuthStore, data: &Value) {
    for (category, keys) in data.as_object().unwrap() {
        for (id, value) in keys.as_object().unwrap() {
            put(store, category, id, value);
        }
    }
}
/// Every key and status session, as upstream's store holds them. Read through
/// the store's own listing, so an encrypted store's HMAC ids don't show.
fn snapshot(store: &SqliteAuthStore) -> Value {
    let mut output: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
    for category in [
        KeyCategory::Session,
        KeyCategory::DeviceList,
        KeyCategory::IdentityKey,
    ] {
        let ids = store.transaction(|tx| tx.key_ids(category)).unwrap();
        for (id, value) in store.get(category, &ids).unwrap() {
            let value = match value {
                KeyValue::Session(value) => value,
                KeyValue::DeviceList(value) => json!(value),
                KeyValue::IdentityKey(value) => json!(value),
                _ => unreachable!(),
            };
            output
                .entry(category.as_str().to_owned())
                .or_default()
                .insert(id, value);
        }
    }
    let status = store
        .transaction(|tx| {
            let mut rows = Vec::new();
            for id in tx.status_session_ids()? {
                let value = tx.status_session(&id)?.unwrap();
                rows.push((id, value));
            }
            Ok(rows)
        })
        .unwrap();
    for (id, value) in status {
        output
            .entry("session".into())
            .or_default()
            .insert(format!("{id}_status"), value);
    }
    json!(output)
}

/// Cases where upstream master #3269 changed 7.3.1's answer: a device list
/// without device 0 is now filled in from the session ids, so these lists no
/// longer win over the index. Each is pinned by its own test below.
const CHANGED_BY_3269: &[&str] = &[
    "empty-device-list-takes-the-requested-device",
    "device-list-wins-over-the-index",
];

fn replay(case: &Value, store: SqliteAuthStore, raw: rusqlite::Connection) {
    let name = case["name"].as_str().unwrap();
    if CHANGED_BY_3269.contains(&name) {
        return;
    }
    put_data(&store, &case["data"]);
    let mut repo = Repository::new(store.clone());
    let mut failed_write = name == "a-failed-write-changes-nothing";
    if failed_write {
        raw.execute_batch("CREATE TRIGGER reject_migration BEFORE INSERT ON signal_keys BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;").unwrap();
    }
    for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
        let args = step["args"].as_array().unwrap();
        let at = format!("{name} step {index}");
        match step["op"].as_str().unwrap() {
            "put" => put(
                &store,
                args[0].as_str().unwrap(),
                args[1].as_str().unwrap(),
                &args[2],
            ),
            "reopen" => repo = Repository::new(store.clone()),
            "migrate" => {
                let result =
                    repo.migrate_session(args[0].as_str().unwrap(), args[1].as_str().unwrap());
                if step["error"].is_null() {
                    assert_eq!(json!(result.unwrap()), step["result"], "{at}");
                } else {
                    assert!(result.is_err(), "{at}: {result:?}");
                }
            }
            op => panic!("unknown step {op}"),
        }
        assert_eq!(snapshot(&store), step["storage"], "{at}");
        if failed_write {
            raw.execute_batch("DROP TRIGGER reject_migration;").unwrap();
            failed_write = false;
        }
    }
}

#[test]
fn migrations_match_upstream_7_3_1() {
    for case in fixtures()["cases"].as_array().unwrap() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("auth.db");
        let store = SqliteAuthStore::open_file(&path).unwrap();
        replay(case, store, rusqlite::Connection::open(&path).unwrap());
    }
}

/// The session-id index of contacts without a device list opens every row of
/// an encrypted store for its real id.
#[test]
fn migrations_match_upstream_7_3_1_in_an_encrypted_store() {
    for case in fixtures()["cases"].as_array().unwrap() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("auth.db");
        let store = SqliteAuthStore::open_file_with_key(&path, &[7; 32]).unwrap();
        replay(case, store, rusqlite::Connection::open(&path).unwrap());
    }
}

fn source_record() -> Value {
    fixtures()["cases"][0]["data"]["session"]["100.0"].clone()
}
#[test]
fn concurrent_clones_move_sessions_once_and_roll_back_partial_writes() {
    let folder = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(folder.path()).unwrap();
    let data = json!({"device-list":{"100":["0","1"]},"session":{"100.0":source_record(),"100.1":source_record()}});
    put_data(&store, &data);
    let repo = Repository::new(store.clone());
    let sql = rusqlite::Connection::open(store.path().unwrap()).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_second BEFORE INSERT ON signal_keys WHEN NEW.id='900_1.1' BEGIN SELECT RAISE(ABORT, 'second move failed'); END;").unwrap();
    assert!(
        repo.migrate_session("100@s.whatsapp.net", "900@lid")
            .is_err()
    );
    assert_eq!(snapshot(&store), data);
    sql.execute_batch("DROP TRIGGER reject_second;").unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
    let threads = (0..8)
        .map(|_| {
            let repo = repo.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                repo.migrate_session("100@s.whatsapp.net", "900@lid")
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let results = threads
        .into_iter()
        .map(|t| t.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(results.iter().map(|r| r.migrated).sum::<usize>(), 2);
    // Only the first finds the PN rows; the others have nothing left to count.
    assert_eq!(results.iter().map(|r| r.total).sum::<usize>(), 2);
    assert_eq!(
        store
            .get(KeyCategory::Session, &["100.0".into(), "100.1".into()])
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        store
            .get(KeyCategory::Session, &["900_1.0".into(), "900_1.1".into()])
            .unwrap()
            .len(),
        2
    );
}

/// A status row that fails to write undoes the chat rows of the same
/// migration.
#[test]
fn a_failed_status_write_undoes_the_chat_moves() {
    let folder = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(folder.path()).unwrap();
    let data = json!({"device-list":{"100":["1"]},"session":{"100.1":source_record(),"100.1_status":source_record()}});
    put_data(&store, &data);
    let sql = rusqlite::Connection::open(store.path().unwrap()).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_status BEFORE INSERT ON status_sessions BEGIN SELECT RAISE(ABORT, 'status failed'); END;").unwrap();
    let repo = Repository::new(store.clone());
    assert!(
        repo.migrate_session("100@s.whatsapp.net", "900@lid")
            .is_err()
    );
    assert_eq!(snapshot(&store), data);
}

/// The listing behind the session-id index is sorted, also where the stored
/// ids are HMACs (the order decides between two names of one device).
#[test]
fn key_ids_are_sorted_in_an_encrypted_store() {
    let folder = tempfile::tempdir().unwrap();
    let store =
        SqliteAuthStore::open_file_with_key(folder.path().join("auth.db"), &[7; 32]).unwrap();
    let ids = (0..40)
        .map(|n| format!("{}.{}", 100 + n * 7 % 13, n))
        .collect::<Vec<_>>();
    for id in &ids {
        store
            .set(&[KeyMutation::put(id, KeyValue::Session(source_record()))])
            .unwrap();
    }
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(
        store
            .transaction(|tx| tx.key_ids(KeyCategory::Session))
            .unwrap(),
        sorted
    );
}

/// Upstream master #3269: a device list without device 0 (as 7.3.0's login
/// left our own) is filled in from the session ids, or with device 0, so the
/// phone's session and the other listed devices move too. The two 7.3.1
/// fixture cases this changes, and a list like the lab's own (`["15"]`)
/// beside a phone session.
#[test]
fn a_device_list_without_the_phone_is_filled_in_from_the_sessions() {
    let case = |name: &str| {
        fixtures()["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap()
            .clone()
    };
    let sessions = |store: &SqliteAuthStore| -> Vec<String> {
        let mut ids = store
            .transaction(|tx| tx.key_ids(KeyCategory::Session))
            .unwrap();
        ids.sort();
        ids
    };
    // ["1"] with rows for devices 1 and 2: both move.
    let store = SqliteAuthStore::in_memory().unwrap();
    put_data(&store, &case("device-list-wins-over-the-index")["data"]);
    let result = Repository::new(store.clone())
        .migrate_session("100@s.whatsapp.net", "900@lid")
        .unwrap();
    assert_eq!(
        json!(result),
        json!({"migrated": 2, "skipped": 0, "total": 2})
    );
    assert_eq!(sessions(&store), ["900_1.1", "900_1.2"]);
    // An empty list takes the stored devices (0 and 7), not only the named one.
    let store = SqliteAuthStore::in_memory().unwrap();
    put_data(
        &store,
        &case("empty-device-list-takes-the-requested-device")["data"],
    );
    let result = Repository::new(store.clone())
        .migrate_session("100:7@s.whatsapp.net", "900@lid")
        .unwrap();
    assert_eq!(
        json!(result),
        json!({"migrated": 2, "skipped": 0, "total": 2})
    );
    assert_eq!(sessions(&store), ["900_1.0", "900_1.7"]);
    // Our own list after a 7.3.0 login: only this device (15), and the phone's
    // session under device 0.
    let store = SqliteAuthStore::in_memory().unwrap();
    let data = case("device-list-wins-over-the-index")["data"].clone();
    put(&store, "session", "100.0", &data["session"]["100.1"]);
    put(&store, "device-list", "100", &json!(["15"]));
    let result = Repository::new(store.clone())
        .migrate_session("100:15@s.whatsapp.net", "900@lid")
        .unwrap();
    assert_eq!(result.migrated, 1);
    assert_eq!(sessions(&store), ["900_1.0"]);
}

/// Upstream master #3647: the move also takes the session of the LID's own
/// device, when the LID names one the stored device list doesn't (with a
/// complete list, session ids aren't read).
#[test]
fn a_move_to_a_lid_with_a_device_takes_that_devices_session() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let session = fixtures()["cases"][0]["data"]["session"]["100.0"].clone();
    store
        .set(&[
            KeyMutation::put("200", KeyValue::DeviceList(vec!["0".into()])),
            KeyMutation::put("200.5", KeyValue::Session(session)),
        ])
        .unwrap();
    Repository::new(store.clone())
        .migrate_session("200@s.whatsapp.net", "2000:5@lid")
        .unwrap();
    let sessions = store
        .transaction(|tx| tx.key_ids(KeyCategory::Session))
        .unwrap();
    assert_eq!(sessions, ["2000_1.5"]);
}
