use baileys_rs::{
    auth::*,
    crypto::{KeyPair, signal_public_key, verify_signature},
    proto,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/auth.json")).unwrap()
}
fn ids(id: &str) -> Vec<String> {
    vec![id.to_owned()]
}
fn eq_key(a: &KeyValue, b: &KeyValue) {
    assert_eq!(
        serde_json::to_value(a).unwrap(),
        serde_json::to_value(b).unwrap()
    );
}

#[test]
fn loads_upstream_credential_defaults_and_preserves_populated_auth() {
    let f = fixture();
    let empty: Credentials = serde_json::from_value(f["empty"].clone()).unwrap();
    empty.validate().unwrap();
    assert_eq!(serde_json::to_value(&empty).unwrap(), f["empty"]);
    assert_eq!(empty.me_id().unwrap_err().status_code(), Some(401));
    let populated: Credentials = serde_json::from_value(f["populated"].clone()).unwrap();
    populated.validate().unwrap();
    assert_eq!(populated.me_id().unwrap(), "test:7@s.whatsapp.net");
    assert_eq!(populated.me.as_ref().unwrap().img_url, Some(None));
    assert_eq!(
        populated.processed_history_messages[0].message_timestamp,
        Some(u64::MAX)
    );
    assert_eq!(populated.extra["customFutureField"], "preserved");
    let value = serde_json::to_value(&populated).unwrap();
    assert_eq!(value["me"]["imgUrl"], Value::Null);
    let restored: Credentials = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(restored).unwrap(), value);
}

#[test]
fn generates_valid_credentials_and_fails_fast_without_me_id() {
    let mut credentials = Credentials::generate().unwrap();
    credentials.validate().unwrap();
    assert_eq!(credentials.next_pre_key_id, 1);
    assert_eq!(credentials.first_unuploaded_pre_key_id, 1);
    assert!((1..=16380).contains(&credentials.registration_id));
    assert_eq!(credentials.signed_pre_key.key_id, 1);
    assert!(verify_signature(
        &credentials.signed_identity_key.public,
        &signal_public_key(&credentials.signed_pre_key.key_pair.public).unwrap(),
        &credentials.signed_pre_key.signature
    ));
    credentials.me = Some(Contact::default());
    assert!(matches!(credentials.me_id(), Err(Error::Unauthenticated)));
    let debug = format!("{credentials:?}");
    assert!(!debug.contains(&credentials.adv_secret_key));
    assert!(!debug.contains("private"));
    credentials.signed_pre_key.signature[0] ^= 1;
    assert!(credentials.validate().is_err());
}

#[test]
fn persists_all_ten_upstream_key_categories_and_credentials_across_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let f = fixture();
    let credentials: Credentials = serde_json::from_value(f["populated"].clone()).unwrap();
    let store = SqliteAuthStore::open(temp.path().join("auth")).unwrap();
    let mut mutations = Vec::new();
    for category in KeyCategory::ALL {
        mutations.push(KeyMutation::put(
            "synthetic",
            KeyValue::from_baileys_json(category, f["keys"][category.as_str()].clone()).unwrap(),
        ));
    }
    store
        .transaction(|tx| {
            tx.save_credentials(&credentials)?;
            tx.set(&mutations)
        })
        .unwrap();
    drop(store);
    let reopened = SqliteAuthStore::open(temp.path().join("auth")).unwrap();
    assert_eq!(
        serde_json::to_value(reopened.load_credentials().unwrap()).unwrap(),
        serde_json::to_value(credentials).unwrap()
    );
    for m in &mutations {
        let values = reopened.get(m.category, &ids("synthetic")).unwrap();
        eq_key(values.get("synthetic").unwrap(), m.value.as_ref().unwrap());
    }
    assert!(
        reopened
            .get(KeyCategory::IdentityKey, &ids("missing"))
            .unwrap()
            .is_empty()
    );
    reopened.clear().unwrap();
    for category in KeyCategory::ALL {
        assert!(
            reopened
                .get(category, &ids("synthetic"))
                .unwrap()
                .is_empty()
        );
    }
    assert!(reopened.load_credentials().unwrap().registered);
}

#[test]
fn atomically_rolls_back_failed_key_and_credential_mutations() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let before = serde_json::to_value(store.load_credentials().unwrap()).unwrap();
    let result = store.transaction(|tx| {
        let mut credentials = tx.load_credentials()?;
        credentials.registered = true;
        tx.save_credentials(&credentials)?;
        tx.set(&[KeyMutation::put("one", KeyValue::IdentityKey(vec![1; 33]))])?;
        tx.transaction(|tx| {
            tx.set(&[KeyMutation {
                category: KeyCategory::PreKey,
                id: "bad".into(),
                value: Some(KeyValue::LidMapping("wrong".into())),
            }])
        })
    });
    assert!(matches!(result, Err(Error::CategoryMismatch)));
    assert_eq!(
        serde_json::to_value(store.load_credentials().unwrap()).unwrap(),
        before
    );
    assert!(
        store
            .get(KeyCategory::IdentityKey, &ids("one"))
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .set(&[
                KeyMutation::put("one", KeyValue::IdentityKey(vec![1; 33])),
                KeyMutation {
                    category: KeyCategory::DeviceList,
                    id: "bad".into(),
                    value: Some(KeyValue::LidMapping("bad".into()))
                }
            ])
            .is_err()
    );
    assert!(
        store
            .get(KeyCategory::IdentityKey, &ids("one"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn only_deletes_prekeys_loaded_in_the_transaction() {
    let store = SqliteAuthStore::in_memory().unwrap();
    store
        .set(&[KeyMutation::put(
            "1",
            KeyValue::PreKey(KeyPair::from_private([1; 32])),
        )])
        .unwrap();
    store
        .transaction(|tx| tx.set(&[KeyMutation::delete(KeyCategory::PreKey, "1")]))
        .unwrap();
    assert!(
        store
            .get(KeyCategory::PreKey, &ids("1"))
            .unwrap()
            .contains_key("1")
    );
    store
        .transaction(|tx| {
            tx.get(KeyCategory::PreKey, &ids("1"))?;
            tx.transaction(|tx| tx.set(&[KeyMutation::delete(KeyCategory::PreKey, "1")]))
        })
        .unwrap();
    assert!(
        store
            .get(KeyCategory::PreKey, &ids("1"))
            .unwrap()
            .is_empty()
    );
    store
        .set(&[KeyMutation::delete(KeyCategory::PreKey, "missing")])
        .unwrap();
}

#[test]
fn allocates_and_acknowledges_prekey_batches_atomically() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let batch = store.transaction(|tx| tx.allocate_prekeys(3)).unwrap();
    assert_eq!(batch.new_pre_keys.len(), 3);
    assert_eq!(batch.last_pre_key_id, 3);
    let reused = store.transaction(|tx| tx.allocate_prekeys(2)).unwrap();
    assert!(reused.new_pre_keys.is_empty());
    let credentials = store.load_credentials().unwrap();
    assert_eq!(credentials.next_pre_key_id, 4);
    assert_eq!(credentials.first_unuploaded_pre_key_id, 1);
    store.transaction(|tx| tx.mark_prekeys_uploaded(2)).unwrap();
    let batch = store.transaction(|tx| tx.allocate_prekeys(3)).unwrap();
    assert_eq!(batch.new_pre_keys.len(), 2);
    assert_eq!(batch.first_pre_key_id, 3);
    assert_eq!(batch.last_pre_key_id, 5);
    assert!(store.transaction(|tx| tx.mark_prekeys_uploaded(6)).is_err());
    let before = store.load_credentials().unwrap().next_pre_key_id;
    let result: Result<(), Error> = store.transaction(|tx| {
        tx.allocate_prekeys(10)?;
        Err(Error::PreKeyRange)
    });
    assert!(result.is_err());
    assert_eq!(store.load_credentials().unwrap().next_pre_key_id, before);
    assert!(store.transaction(|tx| tx.allocate_prekeys(0)).is_err());
}

/// Upstream master #3413 (`prekeys-node-update.test.ts`, "gives no missing
/// ID a new key"): when a key of the not-yet-confirmed range is gone (its
/// save failed, or it was sent, used and the upload's answer got lost), the
/// whole range is left behind and a fresh one starts at `next_pre_key_id`;
/// a missing ID never gets another key, and a failed upload sends the same
/// keys again.
#[test]
fn a_missing_unconfirmed_prekey_leaves_its_range_behind() {
    for missing in [vec![1, 2, 3, 4, 5], vec![2]] {
        let store = SqliteAuthStore::in_memory().unwrap();
        store.transaction(|tx| tx.allocate_prekeys(5)).unwrap();
        let deletes: Vec<_> = missing
            .iter()
            .map(|id: &u32| KeyMutation::delete(KeyCategory::PreKey, id.to_string()))
            .collect();
        store.set(&deletes).unwrap();

        let batch = store.transaction(|tx| tx.allocate_prekeys(7)).unwrap();
        assert_eq!((batch.first_pre_key_id, batch.last_pre_key_id), (6, 12));
        assert_eq!(batch.new_pre_keys.len(), 7);
        let credentials = store.load_credentials().unwrap();
        assert_eq!(credentials.next_pre_key_id, 13);
        assert_eq!(credentials.first_unuploaded_pre_key_id, 6);
        // The upload failed: the next one sends the same keys again.
        let again = store.transaction(|tx| tx.allocate_prekeys(7)).unwrap();
        assert_eq!((again.first_pre_key_id, again.last_pre_key_id), (6, 12));
        assert!(again.new_pre_keys.is_empty());
        let ids: Vec<_> = missing.iter().map(u32::to_string).collect();
        assert!(store.get(KeyCategory::PreKey, &ids).unwrap().is_empty());
        store
            .transaction(|tx| tx.mark_prekeys_uploaded(12))
            .unwrap();
        assert_eq!(
            store
                .load_credentials()
                .unwrap()
                .first_unuploaded_pre_key_id,
            13
        );
    }
    // Only the IDs a batch sends again are checked: a missing key past them
    // leaves the range in place.
    let store = SqliteAuthStore::in_memory().unwrap();
    store.transaction(|tx| tx.allocate_prekeys(5)).unwrap();
    store
        .set(&[KeyMutation::delete(KeyCategory::PreKey, "5")])
        .unwrap();
    let batch = store.transaction(|tx| tx.allocate_prekeys(3)).unwrap();
    assert_eq!((batch.first_pre_key_id, batch.last_pre_key_id), (1, 3));
    assert!(batch.new_pre_keys.is_empty());
    // Nothing missing: the unconfirmed keys are sent again, as before.
    let store = SqliteAuthStore::in_memory().unwrap();
    store.transaction(|tx| tx.allocate_prekeys(5)).unwrap();
    let batch = store.transaction(|tx| tx.allocate_prekeys(7)).unwrap();
    assert_eq!((batch.first_pre_key_id, batch.last_pre_key_id), (1, 7));
    assert_eq!(batch.new_pre_keys.len(), 2);
}

#[test]
fn independent_database_handles_serialize_concurrent_transactions() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().join("auth");
    let store = SqliteAuthStore::open(&folder).unwrap();
    store
        .set(&[KeyMutation::put("counter", KeyValue::Session(json!(0)))])
        .unwrap();
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let store = SqliteAuthStore::open(&folder).unwrap();
            std::thread::spawn(move || {
                for _ in 0..20 {
                    store
                        .transaction(|tx| {
                            let current = tx.get(KeyCategory::Session, &ids("counter"))?;
                            let KeyValue::Session(n) = current.get("counter").unwrap() else {
                                panic!()
                            };
                            tx.set(&[KeyMutation::put(
                                "counter",
                                KeyValue::Session(json!(n.as_u64().unwrap() + 1)),
                            )])
                        })
                        .unwrap();
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    let keys = store.get(KeyCategory::Session, &ids("counter")).unwrap();
    let KeyValue::Session(count) = &keys["counter"] else {
        panic!()
    };
    assert_eq!(count, 80);
}

#[test]
fn exports_and_imports_baileys_folder_snapshots_without_losing_ids() {
    let temp = tempfile::tempdir().unwrap();
    let f = fixture();
    let source = SqliteAuthStore::in_memory().unwrap();
    source
        .save_credentials(&serde_json::from_value(f["populated"].clone()).unwrap())
        .unwrap();
    let mutations: Vec<_> = KeyCategory::ALL
        .into_iter()
        .map(|c| {
            KeyMutation::put(
                "a/b:7",
                KeyValue::from_baileys_json(c, f["keys"][c.as_str()].clone()).unwrap(),
            )
        })
        .collect();
    source.set(&mutations).unwrap();
    let folder = temp.path().join("export");
    let map = source.export_baileys_folder(&folder).unwrap();
    assert!(source.export_baileys_folder(&folder).is_err());
    let destination = SqliteAuthStore::in_memory().unwrap();
    assert!(
        destination
            .import_baileys_folder(&folder, &BTreeMap::new())
            .is_err()
    );
    destination.import_baileys_folder(&folder, &map).unwrap();
    for m in mutations {
        eq_key(
            &destination.get(m.category, &ids("a/b:7")).unwrap()["a/b:7"],
            m.value.as_ref().unwrap(),
        );
    }
    assert_eq!(
        serde_json::to_value(source.load_credentials().unwrap()).unwrap(),
        serde_json::to_value(destination.load_credentials().unwrap()).unwrap()
    );
    source
        .set(&[KeyMutation::put(
            "a__b:7",
            KeyValue::IdentityKey(vec![1; 33]),
        )])
        .unwrap();
    assert!(matches!(
        source.export_baileys_folder(temp.path().join("collision")),
        Err(Error::FileName)
    ));
    assert!(!temp.path().join("collision").exists());
}

#[test]
fn corrupted_credentials_never_generate_a_replacement_identity() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().join("auth");
    let store = SqliteAuthStore::open(&folder).unwrap();
    let path = store.path().unwrap().to_owned();
    drop(store);
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute("UPDATE credentials SET data=?1", [b"broken".as_slice()])
        .unwrap();
    drop(connection);
    assert!(matches!(
        SqliteAuthStore::open(&folder),
        Err(Error::Json(_))
    ));
    let connection = rusqlite::Connection::open(path).unwrap();
    let data: Vec<u8> = connection
        .query_row("SELECT data FROM credentials WHERE id=1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(data, b"broken");
}

#[test]
fn protobuf_auth_data_keeps_long_precision_and_numeric_buffer_objects() {
    let key:proto::message::AppStateSyncKeyData=serde_json::from_value(json!({"keyData":{"1":2,"0":1},"timestamp":{"low":-1,"high":2147483647,"unsigned":false},"fingerprint":{}})).unwrap();
    assert_eq!(key.key_data, Some(vec![1, 2]));
    assert_eq!(key.timestamp, Some(i64::MAX));
    assert!(key.fingerprint.unwrap().device_indexes.is_empty());
}

#[cfg(unix)]
#[test]
fn creates_private_database_and_export_files() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().join("auth");
    let store = SqliteAuthStore::open(&folder).unwrap();
    assert_eq!(
        std::fs::metadata(&folder).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(store.path().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let export = temp.path().join("export");
    store.export_baileys_folder(&export).unwrap();
    assert_eq!(
        std::fs::metadata(export.join("creds.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

#[cfg(unix)]
#[test]
fn opens_a_database_file_at_any_path_and_resumes_it() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().join("nested/session");
    let path = folder.join("whatsapp.db");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    assert_eq!(store.path(), Some(path.as_path()));
    assert_eq!(
        std::fs::metadata(&folder).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let identity = store.load_credentials().unwrap().registration_id;
    drop(store);
    let reopened = SqliteAuthStore::open_file(&path).unwrap();
    assert_eq!(
        reopened.load_credentials().unwrap().registration_id,
        identity
    );
    assert!(matches!(
        SqliteAuthStore::open_file(&folder),
        Err(Error::FileName)
    ));
}

#[test]
fn database_files_use_write_ahead_logging() {
    let temp = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(temp.path()).unwrap();
    let mode: String = rusqlite::Connection::open(store.path().unwrap())
        .unwrap()
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    // In-memory stores still open.
    SqliteAuthStore::in_memory().unwrap();
}

struct CountingStore {
    inner: SqliteAuthStore,
    reads: Arc<AtomicUsize>,
    fail: Arc<AtomicUsize>,
}
impl KeyStore for CountingStore {
    fn get(&self, c: KeyCategory, ids: &[String]) -> Result<BTreeMap<String, KeyValue>, Error> {
        if !ids.is_empty() {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(c, ids)
    }
    fn set(&self, m: &[KeyMutation]) -> Result<(), Error> {
        if self.fail.load(Ordering::SeqCst) > 0 {
            return Err(Error::CategoryMismatch);
        }
        self.inner.set(m)
    }
    fn clear(&self) -> Result<(), Error> {
        self.inner.clear()
    }
}
#[test]
fn cache_reuses_reads_invalidates_and_avoids_publishing_failed_writes() {
    let reads = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicUsize::new(0));
    let store = CachedKeyStore::new(
        CountingStore {
            inner: SqliteAuthStore::in_memory().unwrap(),
            reads: reads.clone(),
            fail: fail.clone(),
        },
        Duration::from_secs(300),
        10,
    );
    store
        .get(KeyCategory::IdentityKey, &ids("missing"))
        .unwrap();
    store
        .get(KeyCategory::IdentityKey, &ids("missing"))
        .unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    store
        .set(&[KeyMutation::put("key", KeyValue::IdentityKey(vec![1; 33]))])
        .unwrap();
    fail.store(1, Ordering::SeqCst);
    assert!(
        store
            .set(&[KeyMutation::put("key", KeyValue::IdentityKey(vec![2; 33]))])
            .is_err()
    );
    eq_key(
        &store.get(KeyCategory::IdentityKey, &ids("key")).unwrap()["key"],
        &KeyValue::IdentityKey(vec![1; 33]),
    );
    fail.store(0, Ordering::SeqCst);
    store.invalidate().unwrap();
    store.get(KeyCategory::IdentityKey, &ids("key")).unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    store.clear().unwrap();
    assert!(
        store
            .get(KeyCategory::IdentityKey, &ids("key"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn crash_writer_child() {
    let Ok(folder) = std::env::var("BAILEYS_RS_SYNTHETIC_CRASH_TEST") else {
        return;
    };
    let store = SqliteAuthStore::open(folder).unwrap();
    let _: Result<(), Error> = store.transaction(|tx| {
        let mut credentials = tx.load_credentials()?;
        credentials.registered = true;
        tx.save_credentials(&credentials)?;
        for index in 0..32 {
            tx.set(&[KeyMutation::put(
                format!("uncommitted-{index}"),
                KeyValue::Session(json!("x".repeat(8192))),
            )])?;
        }
        // Exit without dropping the SQLite transaction or Rust connection.
        std::process::exit(73);
    });
    panic!("crash writer unexpectedly returned");
}

#[test]
fn recovers_uncommitted_credentials_and_keys_after_process_exit() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().join("auth");
    let store = SqliteAuthStore::open(&folder).unwrap();
    let before = serde_json::to_value(store.load_credentials().unwrap()).unwrap();
    store
        .set(&[KeyMutation::put(
            "committed",
            KeyValue::IdentityKey(vec![5; 33]),
        )])
        .unwrap();
    drop(store);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_writer_child"])
        .env("BAILEYS_RS_SYNTHETIC_CRASH_TEST", &folder)
        .output()
        .unwrap()
        .status;
    assert_eq!(status.code(), Some(73));
    let recovered = SqliteAuthStore::open(&folder).unwrap();
    assert_eq!(
        serde_json::to_value(recovered.load_credentials().unwrap()).unwrap(),
        before
    );
    assert!(
        recovered
            .get(KeyCategory::Session, &ids("uncommitted-0"))
            .unwrap()
            .is_empty()
    );
    assert!(
        recovered
            .get(KeyCategory::IdentityKey, &ids("committed"))
            .unwrap()
            .contains_key("committed")
    );
}

#[test]
fn expired_and_zero_capacity_caches_fetch_again() {
    for (ttl, capacity) in [(Duration::ZERO, 10), (Duration::from_secs(300), 0)] {
        let reads = Arc::new(AtomicUsize::new(0));
        let store = CachedKeyStore::new(
            CountingStore {
                inner: SqliteAuthStore::in_memory().unwrap(),
                reads: reads.clone(),
                fail: Arc::new(AtomicUsize::new(0)),
            },
            ttl,
            capacity,
        );
        store
            .get(KeyCategory::IdentityKey, &ids("missing"))
            .unwrap();
        store
            .get(KeyCategory::IdentityKey, &ids("missing"))
            .unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }
}

#[test]
#[ignore = "requires Node and installed npm fixture tooling"]
fn upstream_adapter_resumes_and_updates_rust_export() {
    let temp = tempfile::tempdir().unwrap();
    let source = SqliteAuthStore::in_memory().unwrap();
    let f = fixture();
    source
        .save_credentials(&serde_json::from_value(f["populated"].clone()).unwrap())
        .unwrap();
    let mutations: Vec<_> = KeyCategory::ALL
        .into_iter()
        .map(|c| {
            KeyMutation::put(
                "synthetic",
                KeyValue::from_baileys_json(c, f["keys"][c.as_str()].clone()).unwrap(),
            )
        })
        .collect();
    source.set(&mutations).unwrap();
    let secret = |fill: u8, ts: u64, expires: Option<u64>| MessageSecretRecord {
        secret: vec![fill; 32],
        timestamp_s: Some(ts),
        expires_at_s: expires,
    };
    source
        .put_message_secrets(&[
            ("123-456@g.us_3000@lid_G%5f1".into(), secret(5, 150, None)),
            (
                "4915112345678@s.whatsapp.net_4915112345678@s.whatsapp.net_A1".into(),
                secret(1, 100, Some(160)),
            ),
        ])
        .unwrap();
    let export = temp.path().join("export");
    source.export_baileys_folder(&export).unwrap();
    // BAILEYS_UPSTREAM: the upstream tree (default ../Baileys); BAILEYS_GIT: a
    // Baileys git with tag v7.3.1, whose multi-file adapter then also reads
    // and writes message secrets.
    let git = std::env::var("BAILEYS_GIT").ok();
    let mut command = std::process::Command::new("node");
    command.arg("scripts/check-auth-export.mjs").arg(&export);
    if let Ok(tree) = std::env::var("BAILEYS_UPSTREAM") {
        command.arg(tree);
    } else if git.is_some() {
        command.arg("../Baileys");
    }
    if let Some(git) = &git {
        command.arg(git);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let resumed = SqliteAuthStore::in_memory().unwrap();
    resumed
        .import_baileys_folder(export, &BTreeMap::new())
        .unwrap();
    let credentials = resumed.load_credentials().unwrap();
    assert!(!credentials.registered);
    assert_eq!(credentials.account_sync_counter, 1);
    eq_key(
        &resumed
            .get(KeyCategory::IdentityKey, &ids("synthetic"))
            .unwrap()["synthetic"],
        &KeyValue::IdentityKey(vec![31; 33]),
    );
    assert!(
        resumed
            .get(KeyCategory::DeviceList, &ids("synthetic"))
            .unwrap()
            .is_empty()
    );
    if git.is_some() {
        assert_eq!(
            resumed.message_secret_ids().unwrap(),
            vec![
                "1-2@g.us_5%3a1@lid_UP".to_string(),
                "123-456@g.us_3000@lid_G%5f1".into()
            ]
        );
        assert_eq!(
            resumed.message_secret("1-2@g.us_5%3a1@lid_UP").unwrap(),
            Some(MessageSecretRecord {
                secret: vec![9; 32],
                timestamp_s: Some(77),
                expires_at_s: Some(99)
            })
        );
    } else {
        eprintln!("BAILEYS_GIT not set: 7.3.1's message-secret records not checked");
    }
}

#[test]
fn typescript_folders_import_with_the_token_index_and_other_files() {
    let temp = tempfile::tempdir().unwrap();
    let f = fixture();
    let source = SqliteAuthStore::in_memory().unwrap();
    source
        .save_credentials(&serde_json::from_value(f["populated"].clone()).unwrap())
        .unwrap();
    let token =
        KeyValue::from_baileys_json(KeyCategory::Tctoken, f["keys"]["tctoken"].clone()).unwrap();
    source
        .set(&[KeyMutation::put("__index", token.clone())])
        .unwrap();
    let folder = temp.path().join("export");
    source.export_baileys_folder(&folder).unwrap();
    assert!(folder.join("tctoken-__index.json").is_file());
    // The TypeScript connector keeps its own cache beside the keys.
    std::fs::write(
        folder.join("ephemeral-cache.json"),
        r#"{"1@s.whatsapp.net":86400}"#,
    )
    .unwrap();
    let destination = SqliteAuthStore::in_memory().unwrap();
    destination
        .import_baileys_folder(&folder, &BTreeMap::new())
        .unwrap();
    eq_key(
        &destination
            .get(KeyCategory::Tctoken, &ids("__index"))
            .unwrap()["__index"],
        &token,
    );
}

/// Rust-only `forget_pairing`: afterwards the store holds what a new upstream
/// auth folder holds, plus the durable inbox and other tables in the file.
#[test]
fn forgetting_the_pairing_resets_credentials_and_keys_and_keeps_the_inbox() {
    let f = fixture();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("auth.sqlite3");
    let backup = temp.path().join("auth.sqlite3.logged-out.bak");
    let store = SqliteAuthStore::open_file(&path).unwrap();
    let mut old = store.load_credentials().unwrap();
    old.me = Some(Contact {
        id: "100:5@s.whatsapp.net".into(),
        ..Default::default()
    });
    old.account = Some(proto::AdvSignedDeviceIdentity::default());
    old.registered = true;
    store.save_credentials(&old).unwrap();
    let mutations: Vec<_> = KeyCategory::ALL
        .into_iter()
        .map(|c| {
            KeyMutation::put(
                "synthetic",
                KeyValue::from_baileys_json(c, f["keys"][c.as_str()].clone()).unwrap(),
            )
        })
        .collect();
    store.set(&mutations).unwrap();
    let secret_id = "4915112345678@s.whatsapp.net_4915112345678@s.whatsapp.net_A1";
    store
        .put_message_secrets(&[(
            secret_id.into(),
            MessageSecretRecord {
                secret: vec![1; 32],
                timestamp_s: Some(100),
                expires_at_s: None,
            },
        )])
        .unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "INSERT INTO inbox (key_id,stored_at,data) VALUES ('K',1,x'01');
         CREATE TABLE connector_cache (v TEXT); INSERT INTO connector_cache VALUES ('kept');",
    )
    .unwrap();
    let count = |raw: &rusqlite::Connection, table: &str| -> i64 {
        raw.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    };

    store.forget_pairing(Some(&backup)).unwrap();
    let fresh = store.load_credentials().unwrap();
    assert!(fresh.me.is_none() && fresh.account.is_none() && !fresh.registered);
    assert!(fresh.noise_key.public != old.noise_key.public);
    assert!(fresh.signed_identity_key.public != old.signed_identity_key.public);
    assert!(fresh.adv_secret_key != old.adv_secret_key);
    for category in KeyCategory::ALL {
        assert!(
            store.get(category, &ids("synthetic")).unwrap().is_empty(),
            "{category:?}"
        );
    }
    // Also gone from the handle's memory.
    assert!(store.message_secret(secret_id).unwrap().is_none());
    assert_eq!(count(&raw, "signal_keys"), 0);
    assert_eq!(count(&raw, "message_secrets"), 0);
    assert_eq!(count(&raw, "inbox"), 1);
    assert_eq!(count(&raw, "connector_cache"), 1);
    drop(store);
    let reopened = SqliteAuthStore::open_file(&path).unwrap();
    assert!(reopened.load_credentials().unwrap().noise_key.public == fresh.noise_key.public);

    // The backup is the old database, private like it.
    let copy = SqliteAuthStore::open_file(&backup).unwrap();
    let kept = copy.load_credentials().unwrap();
    assert_eq!(kept.me.as_ref().unwrap().id, "100:5@s.whatsapp.net");
    assert!(kept.noise_key.public == old.noise_key.public);
    assert_eq!(
        copy.get(KeyCategory::Session, &ids("synthetic"))
            .unwrap()
            .len(),
        1
    );
    assert!(copy.message_secret(secret_id).unwrap().is_some());
    drop(copy);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&backup).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // Twice works, and there is one backup: the latest.
    reopened.forget_pairing(Some(&backup)).unwrap();
    let copy = SqliteAuthStore::open_file(&backup).unwrap();
    assert!(copy.load_credentials().unwrap().me.is_none());
    assert!(copy.load_credentials().unwrap().noise_key.public == fresh.noise_key.public);
    let mut names: Vec<_> = std::fs::read_dir(temp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".bak") || n.ends_with(".partial"))
        .collect();
    names.sort();
    assert_eq!(names, ["auth.sqlite3.logged-out.bak"]);
    // Without a backup, nothing is written beside the store.
    reopened.forget_pairing(None).unwrap();
    assert_eq!(count(&raw, "inbox"), 1);
}

/// Upstream master 7f8398f0 and 80b14e4c (`prekeys-node-update.test.ts`,
/// "never replaces a key that another process saved"): IDs that already hold
/// a key are taken, so the batch continues after every saved key.
#[test]
fn a_saved_prekey_is_never_replaced() {
    let store = SqliteAuthStore::in_memory().unwrap();
    store.transaction(|tx| tx.allocate_prekeys(5)).unwrap();
    let saved = store
        .get(KeyCategory::PreKey, &ids("3"))
        .unwrap()
        .remove("3")
        .unwrap();
    // These credentials are older than the keys, as after a restored backup.
    let mut credentials = store.load_credentials().unwrap();
    credentials.next_pre_key_id = 2;
    credentials.first_unuploaded_pre_key_id = 2;
    credentials.last_pre_key_match = Some(json!({"timestamp": 1}));
    store.save_credentials(&credentials).unwrap();
    let batch = store.transaction(|tx| tx.allocate_prekeys(3)).unwrap();
    assert_eq!((batch.first_pre_key_id, batch.last_pre_key_id), (6, 8));
    assert_eq!(batch.new_pre_keys.len(), 3);
    eq_key(
        &store.get(KeyCategory::PreKey, &ids("3")).unwrap()["3"],
        &saved,
    );
    let credentials = store.load_credentials().unwrap();
    assert_eq!(
        (
            credentials.first_unuploaded_pre_key_id,
            credentials.next_pre_key_id
        ),
        (6, 9)
    );
    // An allocation removes the last match, as upstream's upload does.
    assert_eq!(credentials.last_pre_key_match, None);
    // A gap between saved keys is skipped too: it was used up.
    let store = SqliteAuthStore::in_memory().unwrap();
    store.transaction(|tx| tx.allocate_prekeys(5)).unwrap();
    store
        .set(&[KeyMutation::delete(KeyCategory::PreKey, "4")])
        .unwrap();
    let mut credentials = store.load_credentials().unwrap();
    credentials.next_pre_key_id = 1;
    credentials.first_unuploaded_pre_key_id = 1;
    store.save_credentials(&credentials).unwrap();
    let batch = store.transaction(|tx| tx.allocate_prekeys(2)).unwrap();
    assert_eq!(batch.first_pre_key_id, 6);
}

fn pending() -> baileys_rs::prekeys::PendingPreKeyUpload {
    baileys_rs::prekeys::PendingPreKeyUpload {
        since: Some(100),
        sent_at: Some(100),
    }
}

/// Upstream master 6c0ced8b and #3450 (`pre-key-reconnect.test.ts`): an
/// upload is remembered as pending and its keys count as uploaded before
/// they are sent; a confirmation clears it; a busy server's answer puts
/// the keys back for the next try, unless a key was handed out since.
#[test]
fn keys_count_as_uploaded_when_they_are_sent() {
    let store = SqliteAuthStore::in_memory().unwrap();
    // An earlier release left keys unconfirmed: they count as uploaded.
    store.transaction(|tx| tx.allocate_prekeys(3)).unwrap();
    let prepared = store
        .transaction(|tx| tx.prepare_pre_key_upload(5, false, 200, |_, _| unreachable!()))
        .unwrap();
    assert_eq!(
        (
            prepared.batch.first_pre_key_id,
            prepared.batch.last_pre_key_id
        ),
        (4, 8)
    );
    assert_eq!(prepared.keys.len(), 5);
    let credentials = store.load_credentials().unwrap();
    assert_eq!(credentials.first_unuploaded_pre_key_id, 9);
    assert_eq!(
        credentials.pending_pre_key_upload,
        Some(baileys_rs::prekeys::PendingPreKeyUpload {
            since: Some(200),
            sent_at: Some(200)
        })
    );
    // A busy server: the same keys go out again, and the first time stays.
    assert!(
        store
            .transaction(|tx| tx.revert_pre_key_upload(&prepared.revert()))
            .unwrap()
    );
    let credentials = store.load_credentials().unwrap();
    assert_eq!(credentials.first_unuploaded_pre_key_id, 4);
    assert_eq!(credentials.pending_pre_key_upload, Some(Default::default()));
    let again = store
        .transaction(|tx| tx.prepare_pre_key_upload(5, false, 300, |_, _| unreachable!()))
        .unwrap();
    assert_eq!(again.batch.first_pre_key_id, 4);
    assert!(again.batch.new_pre_keys.is_empty());
    assert_eq!(
        store.load_credentials().unwrap().pending_pre_key_upload,
        Some(baileys_rs::prekeys::PendingPreKeyUpload {
            since: Some(300),
            sent_at: Some(300)
        })
    );
    // A retry receipt took a key in the meantime: the cursor stays, so that
    // key is never uploaded again.
    store
        .transaction(|tx| {
            let batch = tx.allocate_fresh_prekeys(1)?;
            tx.mark_prekeys_uploaded(batch.last_pre_key_id)
        })
        .unwrap();
    assert!(
        !store
            .transaction(|tx| tx.revert_pre_key_upload(&again.revert()))
            .unwrap()
    );
    let credentials = store.load_credentials().unwrap();
    assert_eq!(credentials.first_unuploaded_pre_key_id, 10);
    // A later unconfirmed upload keeps the first time.
    let mut credentials = store.load_credentials().unwrap();
    credentials.pending_pre_key_upload = Some(pending());
    store.save_credentials(&credentials).unwrap();
    store
        .transaction(|tx| tx.prepare_pre_key_upload(2, false, 400, |_, _| unreachable!()))
        .unwrap();
    assert_eq!(
        store.load_credentials().unwrap().pending_pre_key_upload,
        Some(baileys_rs::prekeys::PendingPreKeyUpload {
            since: Some(100),
            sent_at: Some(400)
        })
    );
    // The confirmation: nothing pending; only a repair of the current
    // signed key counts as done.
    let key = store.load_credentials().unwrap().signed_pre_key.key_id;
    store
        .transaction(|tx| tx.confirm_pre_key_upload(Some(key + 1), 500))
        .unwrap();
    let credentials = store.load_credentials().unwrap();
    assert_eq!(credentials.pending_pre_key_upload, None);
    assert_eq!(credentials.last_pre_key_repair_timestamp, None);
    store
        .transaction(|tx| tx.confirm_pre_key_upload(Some(key), 600))
        .unwrap();
    assert_eq!(
        store
            .load_credentials()
            .unwrap()
            .last_pre_key_repair_timestamp,
        Some(600)
    );
    store
        .transaction(|tx| tx.confirm_pre_key_upload(None, 700))
        .unwrap();
    assert_eq!(
        store
            .load_credentials()
            .unwrap()
            .last_pre_key_repair_timestamp,
        Some(600)
    );
}

/// Upstream master's repair IDs (`prekey-digest.test.ts`, "the IDs of a
/// repair"): a whole waiting batch is sent again; otherwise the repair
/// starts at a random higher ID.
#[test]
fn a_repair_sends_a_whole_waiting_batch_again_or_jumps() {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut credentials = store.load_credentials().unwrap();
    credentials.pending_pre_key_upload = Some(pending());
    store.save_credentials(&credentials).unwrap();
    store.transaction(|tx| tx.allocate_prekeys(4)).unwrap();
    let mut asked = None;
    let prepared = store
        .transaction(|tx| {
            tx.prepare_pre_key_upload(3, true, 200, |min, max| {
                asked = Some((min, max));
                unreachable!()
            })
        })
        .unwrap();
    assert_eq!(asked, None);
    assert_eq!(
        (
            prepared.batch.first_pre_key_id,
            prepared.batch.last_pre_key_id
        ),
        (1, 3)
    );
    assert!(prepared.batch.new_pre_keys.is_empty());
    // Not a whole batch waits (two of three): the repair jumps.
    let prepared = store
        .transaction(|tx| {
            tx.prepare_pre_key_upload(3, true, 300, |min, max| {
                assert_eq!((min, max), (5, 1 << 23));
                1000
            })
        })
        .unwrap();
    assert_eq!(
        (
            prepared.batch.first_pre_key_id,
            prepared.batch.last_pre_key_id
        ),
        (1000, 1002)
    );
    // A whole batch with a missing key can't be sent again either.
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut credentials = store.load_credentials().unwrap();
    credentials.pending_pre_key_upload = Some(pending());
    store.save_credentials(&credentials).unwrap();
    store.transaction(|tx| tx.allocate_prekeys(3)).unwrap();
    store
        .set(&[KeyMutation::delete(KeyCategory::PreKey, "2")])
        .unwrap();
    let prepared = store
        .transaction(|tx| tx.prepare_pre_key_upload(3, true, 200, |_, _| 50))
        .unwrap();
    assert_eq!(prepared.batch.first_pre_key_id, 50);
    // An ordinary upload never jumps.
    let prepared = store
        .transaction(|tx| tx.prepare_pre_key_upload(3, false, 200, |_, _| unreachable!()))
        .unwrap();
    assert_eq!(prepared.batch.first_pre_key_id, 53);
}
/// Upstream master #3427: opening one new file from several connections at
/// once no longer fails with "database is locked". SQLite reports the switch
/// to WAL as locked at once, without waiting for `busy_timeout`, so it is
/// retried.
#[test]
fn concurrent_opens_of_a_new_store_all_succeed() {
    let mut failures = vec![];
    for _ in 0..40 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.sqlite3");
        let opens: Vec<_> = (0..8)
            .map(|_| {
                let path = path.clone();
                std::thread::spawn(move || {
                    baileys_rs::auth::SqliteAuthStore::open_file(&path)
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                })
            })
            .collect();
        failures.extend(opens.into_iter().filter_map(|o| o.join().unwrap().err()));
    }
    assert!(failures.is_empty(), "{failures:?}");
}
