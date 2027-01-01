//! Upstream master #2438's `ensureNctSalt` against upstream b3c2d0c5
//! (`scripts/generate-nct-salt-fixtures.mjs`, which runs the real function
//! on upstream's own patch encoder, snapshot reader and page applier): the
//! read below the socket, `Synchronizer::read_nct_salt`. The guards before
//! it (the first sync, a salt already there) and the save are the socket's,
//! in `socket_startup.rs`.
use baileys_rs::{
    app_state::*,
    auth::{KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    proto,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/nct_salt.json")).unwrap()
}
fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn response(page: &Value) -> BinaryNode {
    let mut content = vec![];
    if let Some(snapshot) = page["snapshot"].as_str() {
        content.push(BinaryNode::new("snapshot").with_content(NodeContent::Bytes(unhex(snapshot))));
    }
    for patch in page["patches"].as_array().into_iter().flatten() {
        content.push(
            BinaryNode::new("patch")
                .with_content(NodeContent::Bytes(unhex(patch.as_str().unwrap()))),
        );
    }
    BinaryNode::new("iq").with_content(NodeContent::Children(vec![
        BinaryNode::new("sync").with_content(NodeContent::Children(vec![
            BinaryNode::new("collection")
                .attr("name", "regular_high")
                .attr(
                    "has_more_patches",
                    page["more"].as_bool().unwrap().to_string(),
                )
                .with_content(NodeContent::Children(content)),
        ])),
    ]))
}

/// Every scenario that gets past the guards reads the same pages, asks the
/// same IQs and ends the same way as upstream; nothing is saved but the salt.
#[tokio::test]
async fn the_salt_is_read_from_a_fresh_snapshot_as_upstream() {
    let fixture = fixture();
    let snapshots: HashMap<String, Vec<u8>> = fixture["snapshots"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(path, plain)| (path.clone(), unhex(plain.as_str().unwrap())))
        .collect();
    let mut ran = 0;
    for scenario in fixture["scenarios"].as_array().unwrap() {
        let label = scenario["label"].as_str().unwrap();
        // The guards: the socket's.
        if scenario["counter"] == 0 || !scenario["present"].is_null() {
            assert_eq!(scenario["requests"], json!([]), "{label}");
            continue;
        }
        ran += 1;
        let store = SqliteAuthStore::in_memory().unwrap();
        let mut saved = new_lthash_state();
        saved.version = scenario["saved"].as_u64().unwrap();
        let mut keys = vec![KeyMutation::put(
            "regular_high",
            KeyValue::AppStateSyncVersion(saved.clone()),
        )];
        if scenario["keyMissing"] != true {
            keys.push(KeyMutation::put(
                fixture["keyId"].as_str().unwrap(),
                KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                    key_data: Some(unhex(fixture["key"].as_str().unwrap())),
                    ..Default::default()
                }),
            ));
        }
        store.set(&keys).unwrap();
        let snapshots = snapshots.clone();
        let downloader = BlobDownloader::new(move |reference: proto::ExternalBlobReference| {
            let plain = snapshots
                .get(reference.direct_path.as_deref().unwrap())
                .cloned();
            async move { plain.ok_or(Error::Lookup("no snapshot".into())) }
        });
        let pages: Arc<Mutex<Vec<Value>>> =
            Arc::new(Mutex::new(scenario["pages"].as_array().unwrap().clone()));
        let asked: Arc<Mutex<Vec<Value>>> = Arc::default();
        let transport = {
            let (pages, asked, downloader) = (pages.clone(), asked.clone(), downloader.clone());
            CollectionTransport::new(move |requests: Vec<CollectionRequest>| {
                let (pages, asked, downloader) = (pages.clone(), asked.clone(), downloader.clone());
                async move {
                    let query = collection_query(&requests);
                    let attrs = &query
                        .child("sync")
                        .unwrap()
                        .child("collection")
                        .unwrap()
                        .attrs;
                    assert_eq!(attrs["name"], "regular_high");
                    asked.lock().unwrap().push(
                        json!({"version": attrs["version"], "return_snapshot": attrs["return_snapshot"]}),
                    );
                    let page = {
                        let mut pages = pages.lock().unwrap();
                        (!pages.is_empty()).then(|| pages.remove(0))
                    };
                    let page = page
                        .filter(|p| p["fail"].is_null())
                        .ok_or(Error::Transport {
                            message: "Connection Closed".into(),
                            status_code: None,
                        })?;
                    extract_collections(&response(&page), &downloader).await
                }
            })
        };
        let sync = Synchronizer::new(
            Arc::new(store.clone()),
            KeyProvider::from_store(store.clone()),
            downloader,
            transport,
        );
        let verify = &scenario["verify"];
        let options = SyncOptions {
            verify_snapshot: verify["snapshot"].as_bool().unwrap(),
            verify_patch: verify["patch"].as_bool().unwrap(),
        };
        let result = sync.read_nct_salt(&options, &|| true).await;
        assert_eq!(
            *asked.lock().unwrap(),
            scenario["requests"].as_array().unwrap().clone(),
            "{label}"
        );
        let expected = &scenario["result"];
        match result {
            Ok(SaltLookup::Found(salt)) => {
                assert_eq!(expected, &json!({"ok": true}), "{label}");
                assert_eq!(
                    json!([{"name": "creds.update", "nctSalt": hex(&salt)}]),
                    scenario["events"],
                    "{label}"
                );
            }
            Ok(SaltLookup::Interrupted) => panic!("{label}: interrupted"),
            Err(error) => {
                assert_eq!(scenario["events"], json!([]), "{label}: {error}");
                assert!(expected["error"].is_string(), "{label}: {error}");
                match &error {
                    Error::MissingKey(id) => {
                        assert_eq!(expected["missingKeyIds"], json!([id]), "{label}");
                    }
                    Error::Transport { status_code, .. } => {
                        assert_eq!(expected["missingKey"], false, "{label}");
                        assert_eq!(json!(status_code), expected["status"], "{label}: {error}");
                    }
                    other => panic!("{label}: {other}"),
                }
            }
        }
        // Nothing but the salt: the saved state is as it was.
        let after = sync.read_state("regular_high").await.unwrap();
        assert_eq!(after.version, saved.version, "{label}");
        assert_eq!(after.hash, saved.hash, "{label}");
        assert!(sync.blocked_collections().await.is_empty(), "{label}");
    }
    assert_eq!(ran, 13);
}

/// A connection that ends on the way stops the read, with nothing found.
#[tokio::test]
async fn a_closed_connection_ends_the_read_without_a_salt() {
    let fixture = fixture();
    let scenario = &fixture["scenarios"][0];
    let store = SqliteAuthStore::in_memory().unwrap();
    store
        .set(&[KeyMutation::put(
            fixture["keyId"].as_str().unwrap(),
            KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                key_data: Some(unhex(fixture["key"].as_str().unwrap())),
                ..Default::default()
            }),
        )])
        .unwrap();
    let plain = unhex(fixture["snapshots"]["/with-salt"].as_str().unwrap());
    let downloader = BlobDownloader::new(move |_: proto::ExternalBlobReference| {
        let plain = plain.clone();
        async move { Ok(plain) }
    });
    let open = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let page = scenario["pages"][0].clone();
    let transport = {
        let (open, downloader) = (open.clone(), downloader.clone());
        CollectionTransport::new(move |_| {
            let (open, downloader, page) = (open.clone(), downloader.clone(), page.clone());
            async move {
                open.store(false, std::sync::atomic::Ordering::SeqCst);
                extract_collections(&response(&page), &downloader).await
            }
        })
    };
    let sync = Synchronizer::new(
        Arc::new(store.clone()),
        KeyProvider::from_store(store.clone()),
        downloader,
        transport,
    );
    let result = sync
        .read_nct_salt(&SyncOptions::default(), &|| {
            open.load(std::sync::atomic::Ordering::SeqCst)
        })
        .await
        .unwrap();
    assert_eq!(result, SaltLookup::Interrupted);
}
