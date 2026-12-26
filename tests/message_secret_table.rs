//! The `message_secrets` table of `SqliteAuthStore` (upstream's `message-secret`
//! key type, kept in its own table): plain and encrypted, export and import
//! in upstream's file format, encryption in place and `clear`.
use baileys_rs::auth::*;
use rusqlite::Connection;
use std::{collections::BTreeMap, path::Path};

const KEY: [u8; 32] = [7; 32];
const CHAT: &str = "4915112345678@s.whatsapp.net";
const GROUP: &str = "123-456@g.us";
/// Bytes of a secret that must not appear in an encrypted file.
const SECRET_MARK: &[u8] = b"SECRET-MARKER-0123456789-ABCDEFG";

fn record(fill: u8, ts: Option<u64>) -> MessageSecretRecord {
    MessageSecretRecord {
        secret: vec![fill; 32],
        timestamp_s: ts,
        expires_at_s: ts.map(|t| t + 60),
    }
}
fn records() -> Vec<(String, MessageSecretRecord)> {
    vec![
        (format!("{CHAT}_{CHAT}_A1"), record(1, Some(100))),
        (
            format!("{CHAT}_100@s.whatsapp.net_A2"),
            record(2, Some(200)),
        ),
        (format!("{CHAT}_{CHAT}_A3"), record(3, None)),
        (
            format!("{GROUP}_300@s.whatsapp.net_G1"),
            MessageSecretRecord {
                secret: SECRET_MARK.to_vec(),
                timestamp_s: Some(150),
                expires_at_s: None,
            },
        ),
        (format!("{GROUP}_3000@lid_G1"), record(5, Some(150))),
        (
            format!("{GROUP}_400@s.whatsapp.net_G2"),
            record(6, Some(150)),
        ),
    ]
}
fn ids(store: &SqliteAuthStore) -> Vec<String> {
    store.message_secret_ids().unwrap()
}
fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}
/// The secret as a plaintext store writes it, base64 in its JSON.
fn secret_b64() -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(SECRET_MARK)
}
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}
/// Whether any of the database's files hold a marker in plaintext.
fn plaintext(path: &Path, marker: &[u8]) -> bool {
    ["", "-wal", "-shm"].iter().any(|suffix| {
        std::fs::read(format!("{}{suffix}", path.display()))
            .is_ok_and(|bytes| contains(&bytes, marker))
    })
}
fn raw_rows(path: &Path) -> Vec<(String, String, String)> {
    let connection = Connection::open(path).unwrap();
    let mut statement = connection
        .prepare("SELECT id,chat,msg FROM message_secrets ORDER BY id")
        .unwrap();
    statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The behaviour every store has, plain or encrypted, read through a
/// fresh handle (no records in memory) after `reopen`.
fn exercise(reopen: &dyn Fn() -> SqliteAuthStore) {
    let store = reopen();
    store.put_message_secrets(&records()).unwrap();
    drop(store);
    let store = reopen();
    let all: Vec<_> = records().into_iter().map(|(id, _)| id).collect();
    assert_eq!(ids(&store), sorted(all.clone()));
    for (id, expected) in records() {
        assert_eq!(store.message_secret(&id).unwrap(), Some(expected), "{id}");
    }
    assert_eq!(store.message_secret("a_b_c").unwrap(), None);
    // Every sender's record of one message in a chat.
    assert_eq!(
        store.message_secret_ids_of_message(GROUP, "G1").unwrap(),
        vec![
            format!("{GROUP}_3000@lid_G1"),
            format!("{GROUP}_300@s.whatsapp.net_G1")
        ]
    );
    assert!(
        store
            .message_secret_ids_of_message(CHAT, "G1")
            .unwrap()
            .is_empty()
    );
    // A range keeps what was sent after it and drops records without a time.
    assert_eq!(
        store.delete_chat_message_secrets(CHAT, Some(100)).unwrap(),
        2
    );
    assert_eq!(
        ids(&reopen())
            .into_iter()
            .filter(|id| id.starts_with(CHAT))
            .collect::<Vec<_>>(),
        vec![format!("{CHAT}_100@s.whatsapp.net_A2")]
    );
    assert_eq!(store.delete_chat_message_secrets(CHAT, None).unwrap(), 1);
    assert_eq!(
        store
            .delete_message_secrets(&[format!("{GROUP}_3000@lid_G1"), "x_y_z".into()])
            .unwrap(),
        1
    );
    let store = reopen();
    assert_eq!(
        ids(&store),
        vec![
            format!("{GROUP}_300@s.whatsapp.net_G1"),
            format!("{GROUP}_400@s.whatsapp.net_G2")
        ]
    );
    // An unescaped `_` makes an id ambiguous.
    for bad in ["a_b", "a_b_c_d", "_b_c", "a_b_"] {
        assert!(matches!(
            store.put_message_secrets(&[(bad.into(), record(1, None))]),
            Err(Error::FileName)
        ));
    }
}

#[test]
fn plain_and_encrypted_tables_store_find_and_delete_records() {
    let temp = tempfile::tempdir().unwrap();
    let plain = temp.path().join("plain.sqlite3");
    exercise(&|| SqliteAuthStore::open_file(&plain).unwrap());
    let sealed = temp.path().join("sealed.sqlite3");
    exercise(&|| SqliteAuthStore::open_file_with_key(&sealed, &KEY).unwrap());
    // The same store in memory.
    let memory = SqliteAuthStore::in_memory().unwrap();
    exercise(&|| memory.clone());
}

#[test]
fn an_encrypted_table_holds_no_id_chat_message_or_secret_in_plaintext() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    store.put_message_secrets(&records()).unwrap();
    drop(store);
    let rows = raw_rows(&path);
    assert_eq!(rows.len(), records().len());
    for (id, chat, msg) in &rows {
        for column in [id, chat, msg] {
            assert_eq!(column.len(), 64, "{column}");
            assert!(column.bytes().all(|b| b.is_ascii_hexdigit()));
        }
    }
    // One chat column value per chat, one msg value per message of a chat.
    let chats: std::collections::BTreeSet<_> = rows.iter().map(|r| &r.1).collect();
    let msgs: std::collections::BTreeSet<_> = rows.iter().map(|r| &r.2).collect();
    assert_eq!((chats.len(), msgs.len()), (2, 5));
    let b64 = secret_b64();
    for marker in [
        CHAT.as_bytes(),
        GROUP.as_bytes(),
        b"_G1",
        SECRET_MARK,
        b64.as_bytes(),
    ] {
        assert!(
            !plaintext(&path, marker),
            "{}",
            String::from_utf8_lossy(marker)
        );
    }
}

#[test]
fn a_plaintext_store_holding_secrets_is_encrypted_in_place() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.put_message_secrets(&records()).unwrap();
    drop(store);
    assert!(plaintext(&path, secret_b64().as_bytes()));
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    drop(store);
    // A fresh handle: nothing in memory.
    let store = SqliteAuthStore::open_file_with_key(&path, &KEY).unwrap();
    for (id, expected) in records() {
        assert_eq!(store.message_secret(&id).unwrap(), Some(expected), "{id}");
    }
    assert_eq!(
        store
            .message_secret_ids_of_message(GROUP, "G1")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        store.delete_chat_message_secrets(GROUP, Some(150)).unwrap(),
        3
    );
    drop(store);
    for (id, chat, msg) in raw_rows(&path) {
        assert!([id, chat, msg].iter().all(|c| c.len() == 64));
    }
    let b64 = secret_b64();
    for marker in [
        CHAT.as_bytes(),
        GROUP.as_bytes(),
        SECRET_MARK,
        b64.as_bytes(),
    ] {
        assert!(
            !plaintext(&path, marker),
            "{}",
            String::from_utf8_lossy(marker)
        );
    }
}

#[test]
fn export_writes_upstream_message_secret_files_and_import_reads_them_back() {
    let temp = tempfile::tempdir().unwrap();
    let source = SqliteAuthStore::open_file_with_key(temp.path().join("a.sqlite3"), &KEY).unwrap();
    source.put_message_secrets(&records()).unwrap();
    let export = temp.path().join("export");
    let names = source.export_baileys_folder(&export).unwrap();
    // Upstream's file names and record shape, the secret a Buffer as in every
    // other exported byte field.
    let id = format!("{GROUP}_300@s.whatsapp.net_G1");
    let file = format!("message-secret-{id}.json");
    assert_eq!(names.get(&file), Some(&id));
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(export.join(&file)).unwrap()).unwrap();
    use base64::Engine;
    assert_eq!(
        json,
        serde_json::json!({
            "secret": {"type": "Buffer", "data": base64::engine::general_purpose::STANDARD.encode(SECRET_MARK)},
            "timestampS": 150
        })
    );
    let json: serde_json::Value = serde_json::from_slice(
        &std::fs::read(export.join(format!("message-secret-{CHAT}_{CHAT}_A1.json"))).unwrap(),
    )
    .unwrap();
    assert_eq!(json["timestampS"], 100);
    assert_eq!(json["expiresAtS"], 160);
    let exported = std::fs::read_dir(&export)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("message-secret-")
        })
        .count();
    assert_eq!(exported, records().len());

    // The import replaces the session, so earlier secrets go.
    let target = SqliteAuthStore::open_file(temp.path().join("b.sqlite3")).unwrap();
    target
        .put_message_secrets(&[("old_chat_X".into(), record(9, None))])
        .unwrap();
    target
        .import_baileys_folder(&export, &BTreeMap::new())
        .unwrap();
    assert_eq!(target.message_secret("old_chat_X").unwrap(), None);
    let target = SqliteAuthStore::open_file(temp.path().join("b.sqlite3")).unwrap();
    for (id, expected) in records() {
        assert_eq!(target.message_secret(&id).unwrap(), Some(expected), "{id}");
    }
    assert_eq!(ids(&target).len(), records().len());

    // A record as upstream writes it: secret as a Buffer of bytes, a base64
    // text also read, as `toMessageSecretBytes` does.
    let folder = temp.path().join("upstream");
    source.export_baileys_folder(&folder).unwrap();
    for entry in std::fs::read_dir(&folder).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("message-secret-")
        {
            std::fs::remove_file(path).unwrap();
        }
    }
    std::fs::write(
        folder.join("message-secret-1-2@g.us_5%3a1@lid_ID%5f1.json"),
        br#"{"secret":{"type":"Buffer","data":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="},"timestampS":5}"#,
    )
    .unwrap();
    std::fs::write(
        folder.join("message-secret-x@s.whatsapp.net_x@s.whatsapp.net_B.json"),
        br#"{"secret":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="}"#,
    )
    .unwrap();
    let target = SqliteAuthStore::in_memory().unwrap();
    target
        .import_baileys_folder(&folder, &BTreeMap::new())
        .unwrap();
    assert_eq!(
        ids(&target),
        vec![
            "1-2@g.us_5%3a1@lid_ID%5f1".to_string(),
            "x@s.whatsapp.net_x@s.whatsapp.net_B".into()
        ]
    );
    assert_eq!(
        target.message_secret("1-2@g.us_5%3a1@lid_ID%5f1").unwrap(),
        Some(MessageSecretRecord {
            secret: vec![1; 32],
            timestamp_s: Some(5),
            expires_at_s: None
        })
    );
    assert_eq!(
        target
            .message_secret("x@s.whatsapp.net_x@s.whatsapp.net_B")
            .unwrap()
            .unwrap()
            .secret,
        vec![2; 32]
    );
    // A file whose name holds an unescaped `_` is ambiguous.
    std::fs::write(
        folder.join("message-secret-a_b_c_d.json"),
        br#"{"secret":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="}"#,
    )
    .unwrap();
    assert!(matches!(
        SqliteAuthStore::in_memory()
            .unwrap()
            .import_baileys_folder(&folder, &BTreeMap::new()),
        Err(Error::FileName)
    ));
}

#[test]
fn clear_empties_the_table_and_the_records_in_memory() {
    let store = SqliteAuthStore::in_memory().unwrap();
    store.put_message_secrets(&records()).unwrap();
    let other = store.clone();
    assert!(other.message_secret(&records()[0].0).unwrap().is_some());
    store.clear().unwrap();
    assert!(ids(&store).is_empty());
    for (id, _) in records() {
        assert_eq!(other.message_secret(&id).unwrap(), None, "{id}");
    }
}

#[test]
fn a_database_from_before_the_table_and_one_with_it_both_open() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store
        .set(&[KeyMutation::put(
            "1@s.whatsapp.net",
            KeyValue::LidMapping("2@lid".into()),
        )])
        .unwrap();
    drop(store);
    // As an older build left it: no table, schema version 1.
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch("DROP TABLE message_secrets")
        .unwrap();
    let version: u32 = connection
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 1);
    drop(connection);
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.put_message_secrets(&records()).unwrap();
    drop(store);
    // Reopened with the table and its rows: nothing changes, and the schema
    // version an older build accepts stays.
    let store = SqliteAuthStore::open_file(&path).unwrap();
    assert_eq!(ids(&store).len(), records().len());
    drop(store);
    let connection = Connection::open(&path).unwrap();
    let version: u32 = connection
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 1);
}

#[test]
fn records_in_memory_are_read_first_and_deletes_reach_them() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let wipe = || {
        Connection::open(&path)
            .unwrap()
            .execute_batch("DELETE FROM message_secrets")
            .unwrap()
    };
    let (a, b) = (
        format!("{CHAT}_{CHAT}_A1"),
        format!("{GROUP}_300@s.whatsapp.net_G1"),
    );
    // Written through this handle: readable from memory without its row (as
    // after a failed write), not through a new handle.
    let store = SqliteAuthStore::open_file(&path).unwrap();
    store.put_message_secrets(&records()).unwrap();
    wipe();
    assert!(store.message_secret(&a).unwrap().is_some());
    assert_eq!(
        SqliteAuthStore::open_file(&path)
            .unwrap()
            .message_secret(&a)
            .unwrap(),
        None
    );
    // A read from the table is kept in memory too.
    store.put_message_secrets(&records()).unwrap();
    let fresh = SqliteAuthStore::open_file(&path).unwrap();
    assert!(fresh.message_secret(&b).unwrap().is_some());
    wipe();
    assert!(fresh.message_secret(&b).unwrap().is_some());
    // Deletes take records out of memory as well.
    store
        .delete_message_secrets(std::slice::from_ref(&a))
        .unwrap();
    assert_eq!(store.message_secret(&a).unwrap(), None);
    store.delete_chat_message_secrets(GROUP, None).unwrap();
    assert_eq!(store.message_secret(&b).unwrap(), None);
}
