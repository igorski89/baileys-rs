//! App-state sync keys shared again under the same id (upstream 7.3.0,
//! 0d46ab01 and a9b686a8): earlier keys are kept, and each snapshot or patch is
//! read with the stored version whose value MAC matches its records.
use baileys_rs::{
    app_state::{
        BlobDownloader, CollectionResponse, KeyProvider, PatchCreate, Verification, apply_page,
        encode_patch, new_lthash_state, store_sync_key, sync_key_version_ids,
    },
    auth::{KeyCategory, KeyStore, KeyValue, SqliteAuthStore},
    proto,
};
use std::collections::HashMap;

fn key(byte: u8) -> proto::message::AppStateSyncKeyData {
    proto::message::AppStateSyncKeyData {
        key_data: Some(vec![byte; 32]),
        ..Default::default()
    }
}
fn stored(store: &SqliteAuthStore) -> Vec<Option<u8>> {
    let ids = sync_key_version_ids("AQID");
    let found = store.get(KeyCategory::AppStateSyncKey, &ids).unwrap();
    ids.iter()
        .map(|id| match found.get(id) {
            Some(KeyValue::AppStateSyncKey(k)) => Some(k.key_data.as_ref().unwrap()[0]),
            _ => None,
        })
        .collect()
}
fn share(store: &SqliteAuthStore, byte: u8) -> bool {
    store
        .transaction_with_error::<_, baileys_rs::app_state::Error>(|tx| {
            store_sync_key(tx, "AQID", Some(key(byte)))
        })
        .unwrap()
}

#[test]
fn a_reused_key_id_keeps_earlier_keys_most_recently_replaced_first() {
    let store = SqliteAuthStore::in_memory().unwrap();
    assert!(!share(&store, 1));
    assert_eq!(stored(&store), [Some(1), None, None, None]);
    // The same key again changes nothing.
    assert!(!share(&store, 1));
    assert_eq!(stored(&store), [Some(1), None, None, None]);
    assert!(share(&store, 2));
    assert_eq!(stored(&store), [Some(2), Some(1), None, None]);
    assert!(share(&store, 3));
    assert!(share(&store, 4));
    assert_eq!(stored(&store), [Some(4), Some(3), Some(2), Some(1)]);
    // All slots used: the oldest goes (a9b686a8).
    assert!(share(&store, 5));
    assert_eq!(stored(&store), [Some(5), Some(4), Some(3), Some(2)]);
    // A kept key shared again moves back to the plain id and leaves its slot.
    assert!(share(&store, 3));
    assert_eq!(stored(&store), [Some(3), Some(5), Some(4), Some(2)]);
    // An earlier key shared again takes the plain id back; the one it replaced is kept.
    let store = SqliteAuthStore::in_memory().unwrap();
    share(&store, 1);
    share(&store, 2);
    assert!(share(&store, 1));
    assert_eq!(stored(&store), [Some(1), Some(2), None, None]);
    // A share without key data for an id that holds a key fails, as upstream's
    // does, and changes nothing; for an empty id it is a deletion.
    assert!(
        store
            .transaction_with_error(|tx| store_sync_key(tx, "AQID", None))
            .is_err()
    );
    assert_eq!(stored(&store), [Some(1), Some(2), None, None]);
    // Kept slots holding the same key collapse into one; the slot left over is cleared.
    let store = SqliteAuthStore::in_memory().unwrap();
    store
        .set(
            &sync_key_version_ids("AQID")
                .into_iter()
                .zip([2, 1, 1, 1])
                .map(|(id, byte)| {
                    baileys_rs::auth::KeyMutation::put(id, KeyValue::AppStateSyncKey(key(byte)))
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
    assert!(share(&store, 3));
    assert_eq!(stored(&store), [Some(3), Some(2), Some(1), None]);
    let store = SqliteAuthStore::in_memory().unwrap();
    assert!(
        !store
            .transaction_with_error(|tx| store_sync_key(tx, "AQID", None))
            .unwrap()
    );
    assert_eq!(stored(&store), [None, None, None, None]);
}

fn provider(keys: &[(&str, u8)]) -> KeyProvider {
    let keys: HashMap<String, u8> = keys.iter().map(|(id, b)| (id.to_string(), *b)).collect();
    KeyProvider::new(move |id| {
        let found = keys.get(&id).map(|b| key(*b));
        async move { Ok(found) }
    })
}
fn pin(jid: &str) -> PatchCreate {
    PatchCreate {
        name: "regular_low".into(),
        index: vec!["pin_v1".into(), jid.into()],
        sync_action: proto::SyncActionValue {
            pin_action: Some(proto::sync_action_value::PinAction { pinned: Some(true) }),
            ..Default::default()
        },
        api_version: 5,
        operation: proto::syncd_mutation::SyncdOperation::Set as i32,
    }
}

#[tokio::test]
async fn each_patch_is_read_with_the_key_version_its_records_were_made_with() {
    // Two patches under one key id, made with two different keys.
    let first = encode_patch(
        &pin("1@s.whatsapp.net"),
        "AQID",
        &new_lthash_state(),
        &provider(&[("AQID", 1)]),
    )
    .await
    .unwrap();
    let second = encode_patch(
        &pin("2@s.whatsapp.net"),
        "AQID",
        &first.state,
        &provider(&[("AQID", 2)]),
    )
    .await
    .unwrap();
    // The server numbers the patches it hands out; the encoder leaves that to it.
    let (mut first, mut second) = (first, second);
    for (patch, version) in [(&mut first.patch, 1), (&mut second.patch, 2)] {
        patch.version = Some(proto::SyncdVersion {
            version: Some(version),
        });
    }
    let page = || CollectionResponse {
        patches: vec![first.patch.clone(), second.patch.clone()],
        has_more_patches: false,
        snapshot: None,
    };
    let downloader = BlobDownloader::new(|_| async { unreachable!() });
    let verify = Verification {
        snapshot: true,
        patch: true,
    };
    let pinned = |page: &baileys_rs::app_state::Page| {
        let mut jids: Vec<_> = page
            .mutations
            .values()
            .map(|m| m.index[1].as_str().unwrap().to_owned())
            .collect();
        jids.sort();
        jids
    };
    // The key received last is under the plain id, the earlier one under `.1`.
    let both = apply_page(
        "regular_low",
        page(),
        &new_lthash_state(),
        &provider(&[("AQID", 2), ("AQID.1", 1)]),
        &downloader,
        verify,
        0,
    )
    .await
    .unwrap();
    assert_eq!(pinned(&both), ["1@s.whatsapp.net", "2@s.whatsapp.net"]);
    assert_eq!(both.state.version, second.state.version);
    assert_eq!(both.state.hash, second.state.hash);
    // With only the newest key, the first patch can't be read: its MAC fails.
    assert!(
        apply_page(
            "regular_low",
            page(),
            &new_lthash_state(),
            &provider(&[("AQID", 2)]),
            &downloader,
            verify,
            0,
        )
        .await
        .is_err()
    );
    // Unverified, the record that doesn't decrypt is skipped and its action lost.
    let newest = apply_page(
        "regular_low",
        page(),
        &new_lthash_state(),
        &provider(&[("AQID", 2)]),
        &downloader,
        Verification::default(),
        0,
    )
    .await
    .unwrap();
    assert_eq!(pinned(&newest), ["2@s.whatsapp.net"]);
}

#[tokio::test]
async fn a_snapshot_is_read_with_the_key_version_its_records_were_made_with() {
    let old = encode_patch(
        &pin("1@s.whatsapp.net"),
        "AQID",
        &new_lthash_state(),
        &provider(&[("AQID", 1)]),
    )
    .await
    .unwrap();
    let record = old.patch.mutations[0].record.clone().unwrap();
    let page = || CollectionResponse {
        patches: vec![],
        has_more_patches: false,
        snapshot: Some(proto::SyncdSnapshot {
            version: Some(proto::SyncdVersion { version: Some(1) }),
            records: vec![record.clone()],
            key_id: record.key_id.clone(),
            ..Default::default()
        }),
    };
    let downloader = BlobDownloader::new(|_| async { unreachable!() });
    let read = |keys: &'static [(&'static str, u8)]| {
        let downloader = &downloader;
        async move {
            apply_page(
                "regular_low",
                page(),
                &new_lthash_state(),
                &provider(keys),
                downloader,
                Verification::default(),
                0,
            )
            .await
            .unwrap()
            .mutations
            .len()
        }
    };
    assert_eq!(read(&[("AQID", 2), ("AQID.1", 1)]).await, 1);
    assert_eq!(read(&[("AQID", 2)]).await, 0);
}
