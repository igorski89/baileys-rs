//! `SqliteAuthStore::open_file_with_key`: encryption at rest (a baileys-rs addition).
use baileys_rs::auth::*;
use rusqlite::{Connection, params};
use std::path::Path;

const KEY: [u8; 32] = [7; 32];
const OTHER_KEY: [u8; 32] = [8; 32];
/// Ids and contents that must not appear in plaintext once a store is encrypted.
const SECRET_ID: &str = "4915112345678@s.whatsapp.net";
const SECRET_DEVICE: &str = "secret-device-marker";

fn keys() -> Vec<KeyMutation> {
    vec![
        KeyMutation::put(SECRET_ID, KeyValue::DeviceList(vec![SECRET_DEVICE.into()])),
        KeyMutation::put("2001@lid", KeyValue::DeviceList(vec!["second".into()])),
        KeyMutation::put(
            "12",
            KeyValue::PreKey(baileys_rs::crypto::KeyPair::generate().unwrap()),
        ),
        KeyMutation::put(
            "200@s.whatsapp.net",
            KeyValue::LidMapping("2000@lid".into()),
        ),
    ]
}
fn device_list(store: &SqliteAuthStore, id: &str) -> Option<Vec<String>> {
    match store
        .get(KeyCategory::DeviceList, &[id.into()])
        .unwrap()
        .remove(id)
    {
        Some(KeyValue::DeviceList(devices)) => Some(devices),
        None => None,
        Some(_) => panic!("wrong category"),
    }
}
/// The main file and its sidecars, read once nothing has them open.
fn files(path: &Path) -> Vec<(String, Option<Vec<u8>>)> {
    ["", "-wal", "-shm"]
        .iter()
        .map(|suffix| {
            let file = format!("{}{suffix}", path.display());
            (suffix.to_string(), std::fs::read(&file).ok())
        })
        .collect()
}
fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}
fn plaintext_left(path: &Path) -> Vec<String> {
    let mut found = vec![];
    for (suffix, bytes) in files(path) {
        let Some(bytes) = bytes else { continue };
        for marker in [SECRET_ID, SECRET_DEVICE, "signedIdentityKey", "noiseKey"] {
            if contains(&bytes, marker) {
                found.push(format!("{marker} in file{suffix}"));
            }
        }
    }
    found
}

#[test]
fn a_new_store_is_encrypted_and_reopens_with_its_key() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    let credentials = store.load_credentials().unwrap();
    store.set(&keys()).unwrap();
    drop(store);
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert_eq!(
        serde_json::to_value(store.load_credentials().unwrap()).unwrap(),
        serde_json::to_value(&credentials).unwrap()
    );
    assert_eq!(
        device_list(&store, SECRET_ID),
        Some(vec![SECRET_DEVICE.into()])
    );
    assert_eq!(device_list(&store, "missing"), None);
    // Deleting goes through the stored id too.
    store
        .set(&[KeyMutation::delete(KeyCategory::DeviceList, SECRET_ID)])
        .unwrap();
    assert_eq!(device_list(&store, SECRET_ID), None);
    drop(store);
    let raw = Connection::open(&path).unwrap();
    let ids: Vec<(String, String)> = raw
        .prepare("SELECT category,id FROM signal_keys ORDER BY category")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // Categories stay readable; ids are HMACs.
    assert!(ids.iter().any(|(c, _)| c == "device-list"));
    for (_, id) in &ids {
        assert_eq!(id.len(), 64, "{id}");
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    }
    drop(raw);
    assert_eq!(plaintext_left(&path), Vec::<String>::new());
}

#[test]
fn a_plaintext_store_is_encrypted_in_place_and_keeps_its_data_and_other_tables() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.set(&keys()).unwrap();
    // Enough records that encrypting them can't just reuse their pages.
    let many: Vec<_> = (0..300)
        .map(|n| {
            KeyMutation::put(
                format!("{n}@lid"),
                KeyValue::DeviceList(vec![format!("{SECRET_DEVICE}-{n}")]),
            )
        })
        .collect();
    store.set(&many).unwrap();
    // A store with a history, as a real one: most rows deleted again, some
    // overwritten, the credentials rewritten, all before secure_delete is on.
    let deleted: Vec<_> = (0..250)
        .map(|n| KeyMutation::delete(KeyCategory::DeviceList, format!("{n}@lid")))
        .collect();
    store.set(&deleted).unwrap();
    for n in 250..260 {
        store
            .set(&[KeyMutation::put(
                format!("{n}@lid"),
                KeyValue::DeviceList(vec![format!("{SECRET_DEVICE}-{n}-new")]),
            )])
            .unwrap();
    }
    for _ in 0..3 {
        let credentials = store.load_credentials().unwrap();
        store.save_credentials(&credentials).unwrap();
    }
    let credentials = serde_json::to_value(store.load_credentials().unwrap()).unwrap();
    let exported = temp.path().join("plain-export");
    let plain_ids = store.export_baileys_folder(&exported).unwrap();
    drop(store);
    // An application's own table in the same file.
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE google_token (token TEXT); INSERT INTO google_token VALUES ('app-token');")
        .unwrap();
    assert!(!plaintext_left(&path).is_empty());

    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    // No plaintext left behind while the store is open, in the file or its log.
    assert_eq!(plaintext_left(&path), Vec::<String>::new());
    assert_eq!(
        serde_json::to_value(store.load_credentials().unwrap()).unwrap(),
        credentials
    );
    assert_eq!(
        device_list(&store, SECRET_ID),
        Some(vec![SECRET_DEVICE.into()])
    );
    assert_eq!(device_list(&store, "2001@lid"), Some(vec!["second".into()]));
    assert_eq!(
        device_list(&store, "299@lid"),
        Some(vec![format!("{SECRET_DEVICE}-299")])
    );
    // The export of an encrypted store has the real ids and the same files.
    let encrypted_export = temp.path().join("encrypted-export");
    assert_eq!(
        store.export_baileys_folder(&encrypted_export).unwrap(),
        plain_ids
    );
    for name in plain_ids
        .keys()
        .chain(std::iter::once(&"creds.json".to_owned()))
    {
        assert_eq!(
            std::fs::read(exported.join(name)).unwrap(),
            std::fs::read(encrypted_export.join(name)).unwrap(),
            "{name}"
        );
    }
    drop(store);
    let token: String = Connection::open(&path)
        .unwrap()
        .query_row("SELECT token FROM google_token", [], |r| r.get(0))
        .unwrap();
    assert_eq!(token, "app-token");
    // No plaintext left in the file or its write-ahead log.
    assert_eq!(plaintext_left(&path), Vec::<String>::new());
    // A second open with the key doesn't encrypt twice.
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert_eq!(
        serde_json::to_value(store.load_credentials().unwrap()).unwrap(),
        credentials
    );
}

#[test]
fn no_key_or_a_wrong_key_fails_and_changes_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    store.set(&keys()).unwrap();
    drop(store);
    let before = files(&path);
    assert!(matches!(
        SqliteAuthStore::open_file(&path).err(),
        Some(Error::Encrypted)
    ));
    assert_eq!(files(&path), before);
    assert!(matches!(
        SqliteAuthStore::open_file_with_key(&path, &OTHER_KEY).err(),
        Some(Error::WrongKey)
    ));
    assert_eq!(files(&path), before);
    assert!(matches!(
        SqliteAuthStore::open(temp.path()).err(),
        Some(Error::Encrypted)
    ));
    assert_eq!(files(&path), before);
    // The right key still opens it.
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert_eq!(
        device_list(&store, SECRET_ID),
        Some(vec![SECRET_DEVICE.into()])
    );
}

/// What versions without encryption do on open: read the credentials as JSON
/// inside the opening transaction. An encrypted record fails there, and the
/// transaction rolls back, so they can't take an encrypted store for a new one.
#[test]
fn versions_without_encryption_fail_on_an_encrypted_store() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    drop(SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap());
    let mut raw = Connection::open(&path).unwrap();
    let tx = raw.transaction().unwrap();
    let data: Vec<u8> = tx
        .query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))
        .unwrap();
    assert!(serde_json::from_slice::<Credentials>(&data).is_err());
}

#[test]
fn a_record_moved_to_another_row_or_altered_fails() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    store.set(&keys()).unwrap();
    drop(store);
    let raw = Connection::open(&path).unwrap();
    let rows: Vec<(String, Vec<u8>)> = raw
        .prepare("SELECT id,data FROM signal_keys WHERE category='device-list'")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows.len(), 2);
    // Swap the two device lists' data.
    for (i, (id, _)) in rows.iter().enumerate() {
        raw.execute(
            "UPDATE signal_keys SET data=?1 WHERE category='device-list' AND id=?2",
            params![rows[1 - i].1, id],
        )
        .unwrap();
    }
    // A pre-key's data under the lid mapping's row: another category.
    let pre_key: Vec<u8> = raw
        .query_row(
            "SELECT data FROM signal_keys WHERE category='pre-key'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    raw.execute(
        "UPDATE signal_keys SET data=?1 WHERE category='lid-mapping'",
        params![pre_key],
    )
    .unwrap();
    drop(raw);
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    for id in [SECRET_ID, "2001@lid"] {
        assert!(matches!(
            store.get(KeyCategory::DeviceList, &[id.into()]),
            Err(Error::Sealed(_))
        ));
    }
    assert!(matches!(
        store.get(KeyCategory::LidMapping, &["200@s.whatsapp.net".into()]),
        Err(Error::Sealed(_))
    ));
    // The untouched pre-key still reads.
    assert_eq!(
        store
            .get(KeyCategory::PreKey, &["12".into()])
            .unwrap()
            .len(),
        1
    );
    drop(store);
    // An altered credentials record fails the open, and changes nothing.
    let raw = Connection::open(&path).unwrap();
    let mut data: Vec<u8> = raw
        .query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))
        .unwrap();
    let last = data.len() - 1;
    data[last] ^= 1;
    raw.execute("UPDATE credentials SET data=?1 WHERE id=1", params![data])
        .unwrap();
    drop(raw);
    assert!(matches!(
        SqliteAuthStore::open_file_with_key(&path, &KEY).err(),
        Some(Error::Sealed(_))
    ));
}

#[test]
fn every_write_uses_a_fresh_nonce() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    let credentials = store.load_credentials().unwrap();
    let read = || -> Vec<u8> {
        Connection::open(&path)
            .unwrap()
            .query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))
            .unwrap()
    };
    store.save_credentials(&credentials).unwrap();
    let first = read();
    store.save_credentials(&credentials).unwrap();
    assert_ne!(read(), first);
}

/// A scrub that didn't finish (another reader, an error) is retried by the next
/// keyed open, and the marker of a finished one is gone.
#[test]
fn an_unfinished_scrub_is_retried_on_the_next_open() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.set(&keys()).unwrap();
    drop(store);
    drop(SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap());
    let pending = |path: &Path| -> i64 {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM store_meta WHERE name='scrub pending'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(pending(&path), 0);
    // As if the first scrub had been interrupted, with plaintext left behind.
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch(
        "INSERT INTO store_meta (name,value) VALUES ('scrub pending',x'01');
         CREATE TABLE leftover (data TEXT); INSERT INTO leftover VALUES ('secret-device-marker'); DELETE FROM leftover;",
    )
    .unwrap();
    drop(raw);
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert_eq!(pending(&path), 0);
    assert_eq!(plaintext_left(&path), Vec::<String>::new());
    drop(store);
}

/// A reader that keeps the write-ahead log from being emptied leaves the scrub
/// pending; the next keyed open finishes it.
#[test]
fn a_scrub_blocked_by_a_reader_stays_pending() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.set(&keys()).unwrap();
    drop(store);
    let pending = |path: &Path| -> i64 {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM store_meta WHERE name='scrub pending'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let mut reader = Connection::open(&path).unwrap();
    let snapshot = reader.transaction().unwrap();
    let _: i64 = snapshot
        .query_row("SELECT COUNT(*) FROM signal_keys", [], |r| r.get(0))
        .unwrap();
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert_eq!(
        device_list(&store, SECRET_ID),
        Some(vec![SECRET_DEVICE.into()])
    );
    drop(store);
    snapshot.finish().unwrap();
    drop(reader);
    assert_eq!(pending(&path), 1);
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert_eq!(pending(&path), 0);
    assert_eq!(plaintext_left(&path), Vec::<String>::new());
    drop(store);
}

/// Stores opened without a key (every deployment that doesn't ask for
/// encryption) stay as they were: nothing is encrypted or added, so older
/// versions keep reading them.
#[test]
fn a_plaintext_store_opened_without_a_key_is_left_as_it_was() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.set(&keys()).unwrap();
    drop(store);
    let before = files(&path);
    let store = SqliteAuthStore::open_file(&path).unwrap();
    assert_eq!(
        device_list(&store, SECRET_ID),
        Some(vec![SECRET_DEVICE.into()])
    );
    drop(store);
    drop(SqliteAuthStore::open(temp.path()).unwrap());
    // Every byte but SQLite's change counter, which any committed
    // transaction bumps (opening a store always ran one).
    let without_counter = |mut files: Vec<(String, Option<Vec<u8>>)>| {
        if let Some(main) = files[0].1.as_mut() {
            main[24..28].fill(0);
            main[92..96].fill(0);
        }
        files
    };
    assert_eq!(without_counter(files(&path)), without_counter(before));
    // What older versions read: plain JSON credentials and plain key ids.
    let raw = Connection::open(&path).unwrap();
    let tables: i64 = raw
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='store_meta'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
    let data: Vec<u8> = raw
        .query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))
        .unwrap();
    serde_json::from_slice::<Credentials>(&data).unwrap();
    let ids: i64 = raw
        .query_row(
            "SELECT count(*) FROM signal_keys WHERE id=?1",
            params![SECRET_ID],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ids, 1);
}

/// `forget_pairing` on an encrypted store: the new credentials are sealed with
/// the same key, and the backup is an encrypted copy.
#[test]
fn forgetting_the_pairing_keeps_the_store_and_its_backup_encrypted() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let backup = temp.path().join("auth.sqlite3.logged-out.bak");
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    let mut old = store.load_credentials().unwrap();
    old.me = Some(Contact {
        id: "100:5@s.whatsapp.net".into(),
        ..Default::default()
    });
    store.save_credentials(&old).unwrap();
    store.set(&keys()).unwrap();
    store.forget_pairing(Some(&backup)).unwrap();
    let fresh = store.load_credentials().unwrap();
    assert!(fresh.me.is_none());
    assert!(fresh.noise_key.public != old.noise_key.public);
    assert_eq!(device_list(&store, SECRET_ID), None);
    drop(store);

    let reopened = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    assert!(reopened.load_credentials().unwrap().noise_key.public == fresh.noise_key.public);
    drop(reopened);
    assert!(matches!(
        SqliteAuthStore::open_file(&path),
        Err(Error::Encrypted)
    ));
    assert!(matches!(
        SqliteAuthStore::open_file_with_key(&path, &OTHER_KEY),
        Err(Error::WrongKey)
    ));
    assert_eq!(plaintext_left(&path), Vec::<String>::new());

    assert_eq!(plaintext_left(&backup), Vec::<String>::new());
    assert!(matches!(
        SqliteAuthStore::open_file(&backup),
        Err(Error::Encrypted)
    ));
    let copy = SqliteAuthStore::open_file_with_key(&backup, &KEY).unwrap();
    assert_eq!(
        copy.load_credentials()
            .unwrap()
            .me
            .as_ref()
            .unwrap()
            .id
            .clone(),
        "100:5@s.whatsapp.net"
    );
    assert_eq!(
        device_list(&copy, SECRET_ID),
        Some(vec![SECRET_DEVICE.into()])
    );
}
