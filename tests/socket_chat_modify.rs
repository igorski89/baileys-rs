#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    app_state::{self, ChatModification, KeyProvider},
    auth::{Contact, KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};
async fn setup(key: bool) -> (TcpListener, Config, SqliteAuthStore) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        fire_init_queries: false,
        announce_presence_on_connect: false,
        query_timeout: Duration::from_secs(3),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        ..Default::default()
    };
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100:7@s.whatsapp.net".into(),
        ..Default::default()
    });
    if key {
        creds.my_app_state_key_id = Some("AQID".into());
        store
            .set(&[KeyMutation::put(
                "AQID",
                KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                    key_data: Some(vec![7; 32]),
                    ..Default::default()
                }),
            )])
            .unwrap();
    }
    store.save_credentials(&creds).unwrap();
    (listener, config, store)
}
fn collection(request: &BinaryNode) -> &BinaryNode {
    assert_eq!(request.attrs["xmlns"], "w:sync:app:state");
    assert_eq!(request.attrs["type"], "set");
    let collections: Vec<_> = request
        .child("sync")
        .unwrap()
        .children("collection")
        .collect();
    assert_eq!(collections.len(), 1);
    collections[0]
}
// A resync reply with no snapshot or patches leaves the stored version unchanged.
fn unchanged(request: &BinaryNode, name: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                BinaryNode::new("collection").attr("name", name),
            ])),
        ]))
}
#[tokio::test]
async fn chat_modifications_resync_upload_persist_and_publish_own_effects() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let server_store = store.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let provider = KeyProvider::from_store(server_store);
            let mut state = app_state::new_lthash_state();
            for (name, index, version) in [
                ("regular_low", "pin_v1", 0u64),
                ("regular_low", "archive", 1),
                ("regular_high", "mute", 0),
                ("critical_unblock_low", "contact", 0),
            ] {
                // Each patch first resynchronises its collection from the stored version.
                let resync = peer.read().await;
                let requested = collection(&resync);
                assert_eq!(requested.attrs["name"], name);
                assert_eq!(requested.attrs["version"], version.to_string());
                assert_eq!(
                    requested.attrs["return_snapshot"],
                    (version == 0).to_string()
                );
                assert!(requested.child("patch").is_none());
                peer.send(unchanged(&resync, name)).await;
                let upload = peer.read().await;
                let sent = collection(&upload);
                assert_eq!(sent.attrs["name"], name);
                assert_eq!(sent.attrs["version"], version.to_string());
                assert_eq!(sent.attrs["return_snapshot"], "false");
                let Some(NodeContent::Bytes(bytes)) = &sent.child("patch").unwrap().content else {
                    panic!("patch must be binary")
                };
                let mut patch = proto::SyncdPatch::decode(bytes.as_slice()).unwrap();
                assert_eq!(patch.mutations.len(), 1);
                assert_eq!(
                    patch.key_id.as_ref().unwrap().id.as_deref(),
                    Some([1u8, 2, 3].as_slice())
                );
                // The uploaded patch verifies against the previous state with all MACs checked.
                patch.version = Some(proto::SyncdVersion {
                    version: Some(version + 1),
                });
                if version == 0 {
                    state = app_state::new_lthash_state();
                }
                let decoded =
                    app_state::decode_patches(&mut [patch], name, &state, &provider, None, true)
                        .await
                        .unwrap();
                state = decoded.state;
                assert_eq!(state.version, version + 1);
                let mutation = decoded.mutations.values().next().unwrap();
                assert_eq!(mutation.index[0], index);
                assert_eq!(mutation.index[1], "200@s.whatsapp.net");
                let operation = if index == "contact" {
                    proto::syncd_mutation::SyncdOperation::Remove
                } else {
                    proto::syncd_mutation::SyncdOperation::Set
                };
                assert_eq!(mutation.operation, operation as i32);
                peer.result(&upload).await;
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let jid = "200@s.whatsapp.net";
        socket
            .chat_modify(ChatModification::Pin(true), jid)
            .await
            .unwrap();
        socket
            .chat_modify(
                ChatModification::Archive {
                    archive: true,
                    last_messages: None,
                },
                jid,
            )
            .await
            .unwrap();
        socket
            .chat_modify(ChatModification::Mute(Some(1_900_000_000_000)), jid)
            .await
            .unwrap();
        socket.remove_contact(jid).await.unwrap();
        // Own effects are published from the uploaded patch itself. A removed
        // contact is a REMOVE (upstream 7.3.0, 6d854213): its name is cleared,
        // not upserted.
        let (mut pinned, mut archived, mut muted, mut removed) = (false, false, false, false);
        while !(pinned && archived && muted && removed) {
            match events.recv().await.unwrap() {
                Event::ChatsUpdated(updates) => {
                    for update in updates {
                        assert_eq!(update.id, jid);
                        pinned |= matches!(update.pinned, Some(Some(_)));
                        archived |= update.archived == Some(true);
                        muted |= update.mute_end_time == Some(Some(1_900_000_000_000.0));
                    }
                }
                Event::ContactsUpdated(contacts) => {
                    assert_eq!(contacts.len(), 1);
                    assert_eq!(contacts[0].id, jid);
                    assert!(contacts[0].name.is_none());
                    removed = true;
                }
                Event::ContactsUpserted(contacts) => panic!("upserted {contacts:?}"),
                _ => {}
            }
        }
        let versions = store
            .get(
                KeyCategory::AppStateSyncVersion,
                &[
                    "regular_low".to_string(),
                    "regular_high".to_string(),
                    "critical_unblock_low".to_string(),
                ],
            )
            .unwrap();
        for (name, version) in [
            ("regular_low", 2),
            ("regular_high", 1),
            ("critical_unblock_low", 1),
        ] {
            let Some(KeyValue::AppStateSyncVersion(state)) = versions.get(name) else {
                panic!("missing {name} version")
            };
            assert_eq!(state.version, version);
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn a_star_sends_one_regular_high_patch_per_message_with_the_group_sender() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let server_store = store.clone();
        let group = "120363000000000001@g.us";
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let provider = KeyProvider::from_store(server_store);
            let mut state = app_state::new_lthash_state();
            let mut indexes = vec![];
            for version in 0u64..2 {
                let resync = peer.read().await;
                assert_eq!(collection(&resync).attrs["name"], "regular_high");
                peer.send(unchanged(&resync, "regular_high")).await;
                let upload = peer.read().await;
                let sent = collection(&upload);
                assert_eq!(sent.attrs["name"], "regular_high");
                let Some(NodeContent::Bytes(bytes)) = &sent.child("patch").unwrap().content else {
                    panic!("patch must be binary")
                };
                let mut patch = proto::SyncdPatch::decode(bytes.as_slice()).unwrap();
                assert_eq!(patch.mutations.len(), 1);
                patch.version = Some(proto::SyncdVersion {
                    version: Some(version + 1),
                });
                let decoded = app_state::decode_patches(
                    &mut [patch],
                    "regular_high",
                    &state,
                    &provider,
                    None,
                    true,
                )
                .await
                .unwrap();
                state = decoded.state;
                indexes.push(decoded.mutations.values().next().unwrap().index.clone());
                peer.result(&upload).await;
            }
            peer.closed().await;
            indexes
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .star(
                group,
                vec![
                    app_state::StarredMessage {
                        id: "A".into(),
                        from_me: None,
                        participant: Some("300:4@s.whatsapp.net".into()),
                    },
                    app_state::StarredMessage {
                        id: "B".into(),
                        from_me: Some(true),
                        participant: None,
                    },
                ],
                true,
            )
            .await
            .unwrap();
        // Both own effects arrive; the event buffer may merge them into one
        // messages.update.
        let mut starred = String::new();
        while !(starred.contains("\"A\"") && starred.contains("\"B\"")) {
            match events.recv().await.unwrap() {
                Event::MessagesStarred(updates) => starred += &format!("{updates:?}"),
                Event::MessageUpdates(updates) => starred += &format!("{updates:?}"),
                _ => {}
            }
        }
        socket.close().await.unwrap();
        let indexes = server.await.unwrap();
        assert_eq!(
            indexes,
            vec![
                serde_json::json!(["star", group, "A", "0", "300@s.whatsapp.net"]),
                serde_json::json!(["star", group, "B", "1", "0"]),
            ]
        );
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn chat_modifications_require_an_app_state_key_and_valid_input() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(false).await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let missing_key = socket
            .chat_modify(ChatModification::Pin(true), "200@s.whatsapp.net")
            .await
            .unwrap_err();
        assert_eq!(missing_key.status_code(), Some(400));
        assert_eq!(missing_key.to_string(), "App state key not present!");
        // Upstream 8cce3772: a star sends one patch per message, so an empty
        // list sends nothing and succeeds, even without a key.
        socket
            .star("200@s.whatsapp.net", vec![], true)
            .await
            .unwrap();
        let invalid = socket
            .chat_modify(
                ChatModification::DeleteForMe {
                    delete_media: false,
                    key: proto::MessageKey::default(),
                    timestamp: 1,
                },
                "200@s.whatsapp.net",
            )
            .await
            .unwrap_err();
        assert_eq!(invalid.status_code(), Some(400));
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn rejected_patch_upload_keeps_the_synced_version_and_the_retry_continues_from_it() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let server_store = store.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            // Another device muted a chat: one patch ahead of what is stored.
            let provider = KeyProvider::from_store(server_store);
            let remote = app_state::encode_patch(
                &app_state::chat_modification_patch(
                    ChatModification::Mute(Some(1_900_000_000_000)),
                    "300@s.whatsapp.net",
                    1_700_000_000_000,
                )
                .unwrap(),
                "AQID",
                &app_state::new_lthash_state(),
                &provider,
            )
            .await
            .unwrap();
            let mut patch = remote.patch;
            patch.version = Some(proto::SyncdVersion { version: Some(1) });
            for accept in [false, true] {
                // Upstream 7.2.2 saves the synced page before the upload, so the
                // second attempt continues from version 1 and gets nothing new.
                let resync = peer.read().await;
                let requested = collection(&resync);
                let first = !accept;
                assert_eq!(requested.attrs["version"], if first { "0" } else { "1" });
                assert_eq!(requested.attrs["return_snapshot"], first.to_string());
                let patches = if first { vec![patch.clone()] } else { vec![] };
                peer.send(
                    BinaryNode::new("iq")
                        .attr("id", &resync.attrs["id"])
                        .attr("type", "result")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                                BinaryNode::new("collection")
                                    .attr("name", "regular_high")
                                    .attr("version", "1")
                                    .with_content(NodeContent::Children(vec![
                                        BinaryNode::new("patches").with_content(
                                            NodeContent::Children(
                                                patches
                                                    .iter()
                                                    .map(|patch| {
                                                        BinaryNode::new("patch").with_content(
                                                            NodeContent::Bytes(
                                                                patch.encode_to_vec(),
                                                            ),
                                                        )
                                                    })
                                                    .collect(),
                                            ),
                                        ),
                                    ])),
                            ])),
                        ])),
                )
                .await;
                // The upload builds on the resynced version either way.
                let upload = peer.read().await;
                assert_eq!(collection(&upload).attrs["version"], "1");
                if accept {
                    peer.result(&upload).await;
                } else {
                    peer.send(
                        BinaryNode::new("iq")
                            .attr("id", &upload.attrs["id"])
                            .attr("type", "error")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("error")
                                    .attr("code", "409")
                                    .attr("text", "conflict"),
                            ])),
                    )
                    .await;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let stored = || {
            let values = store
                .get(KeyCategory::AppStateSyncVersion, &["regular_high".into()])
                .unwrap();
            match values.get("regular_high") {
                Some(KeyValue::AppStateSyncVersion(state)) => Some(state.version),
                _ => None,
            }
        };
        let jid = "200@s.whatsapp.net";
        let rejected = socket
            .chat_modify(ChatModification::Mute(Some(1_900_000_000_000)), jid)
            .await
            .unwrap_err();
        assert_eq!(rejected.status_code(), Some(409));
        assert_eq!(stored(), Some(1));
        // Let the failed call's events flush so the two resyncs are not merged.
        tokio::time::sleep(Duration::from_millis(250)).await;
        socket
            .chat_modify(ChatModification::Mute(Some(1_900_000_000_000)), jid)
            .await
            .unwrap();
        assert_eq!(stored(), Some(2));
        // The other device's mute is published once, by the first sync.
        let mut remote = 0;
        while remote < 1 {
            if let Event::ChatsUpdated(updates) = events.recv().await.unwrap() {
                remote += updates
                    .iter()
                    .filter(|update| update.id == "300@s.whatsapp.net")
                    .count();
            }
        }
        // ... and not again by the second.
        while let Ok(event) = events.try_recv() {
            if let Event::ChatsUpdated(updates) = event {
                assert!(updates.iter().all(|u| u.id != "300@s.whatsapp.net"));
            }
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream 7.2.2's `appStateQuery`: a collection answering `type="error"`
/// fails the IQ. Two failed syncs give the collection up, and the patch is
/// refused with 409; a refused upload saves nothing.
#[tokio::test]
async fn unsynchronized_collection_is_409_and_a_collection_error_fails_the_upload() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let errored = |request: &BinaryNode, error: Option<(&str, &str)>| {
            let mut collection = BinaryNode::new("collection")
                .attr("name", "regular_high")
                .attr("type", "error");
            if let Some((code, text)) = error {
                collection = collection.with_content(NodeContent::Children(vec![
                    BinaryNode::new("error")
                        .attr("code", code)
                        .attr("text", text),
                ]));
            }
            BinaryNode::new("iq")
                .attr("id", &request.attrs["id"])
                .attr("type", "result")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("sync").with_content(NodeContent::Children(vec![collection])),
                ]))
        };
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            // First patch: both sync attempts answer type="error".
            for _ in 0..2 {
                let request = peer.read().await;
                assert!(collection(&request).child("patch").is_none());
                peer.send(errored(&request, None)).await;
            }
            // Second patch: the sync gets an empty collection, the upload an error.
            let request = peer.read().await;
            assert!(collection(&request).child("patch").is_none());
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &request.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                            BinaryNode::new("collection")
                                .attr("name", "regular_high")
                                .attr("version", "0"),
                        ])),
                    ])),
            )
            .await;
            let upload = peer.read().await;
            assert!(collection(&upload).child("patch").is_some());
            assert_eq!(collection(&upload).attrs["version"], "0");
            peer.send(errored(&upload, Some(("400", "refused")))).await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let stored = || {
            store
                .get(KeyCategory::AppStateSyncVersion, &["regular_high".into()])
                .unwrap()
                .is_empty()
        };
        let jid = "200@s.whatsapp.net";
        let mute = || ChatModification::Mute(Some(1_900_000_000_000));
        let unsynced = socket.chat_modify(mute(), jid).await.unwrap_err();
        assert_eq!(unsynced.status_code(), Some(409));
        assert_eq!(
            unsynced.to_string(),
            "app-state collection is not synchronized"
        );
        assert!(stored());
        let refused = socket.chat_modify(mute(), jid).await.unwrap_err();
        assert_eq!(refused.status_code(), Some(500));
        assert!(refused.to_string().contains("refused"), "{refused}");
        assert!(stored());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream 7.2.2 checks the connection before the sync result: a patch whose
/// connection ends during its sync fails with 428, not 409.
#[tokio::test]
async fn patch_whose_connection_ends_during_the_sync_is_428() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let request = peer.read().await;
            assert!(collection(&request).child("patch").is_none());
            // Gone without an answer.
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let closed = socket
            .chat_modify(
                ChatModification::Mute(Some(1_900_000_000_000)),
                "200@s.whatsapp.net",
            )
            .await
            .unwrap_err();
        assert_eq!(closed.status_code(), Some(428), "{closed}");
        assert!(
            store
                .get(KeyCategory::AppStateSyncVersion, &["regular_high".into()])
                .unwrap()
                .is_empty()
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Rust-only: a caller that stops waiting for a patch does not leave its
/// upload half done; the patch finishes and its state is saved.
#[tokio::test]
async fn a_dropped_patch_still_finishes_its_upload() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let (upload_seen, uploaded) = tokio::sync::oneshot::channel();
        let (dropped, dropped_seen) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let request = peer.read().await;
            assert!(collection(&request).child("patch").is_none());
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &request.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                            BinaryNode::new("collection")
                                .attr("name", "regular_high")
                                .attr("version", "0"),
                        ])),
                    ])),
            )
            .await;
            let upload = peer.read().await;
            assert!(collection(&upload).child("patch").is_some());
            upload_seen.send(()).unwrap();
            dropped_seen.await.unwrap();
            peer.result(&upload).await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        tokio::select! {
            result = socket.chat_modify(
                ChatModification::Mute(Some(1_900_000_000_000)),
                "200@s.whatsapp.net",
            ) => panic!("finished before the upload was answered: {result:?}"),
            _ = uploaded => {}
        }
        dropped.send(()).unwrap();
        timeout(Duration::from_secs(2), async {
            loop {
                let values = store
                    .get(KeyCategory::AppStateSyncVersion, &["regular_high".into()])
                    .unwrap();
                if matches!(values.get("regular_high"), Some(KeyValue::AppStateSyncVersion(s)) if s.version == 1)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3289: an upload the server refuses with 409 (another
/// device changed the collection after our sync) is synced and built again,
/// three tries in all, each signed with the key active at that try
/// (79928a19). Three conflicts fail with 409.
#[tokio::test]
async fn a_conflicting_upload_is_synced_and_sent_again_with_the_active_key() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let server_store = store.clone();
        let conflict = |request: &BinaryNode| {
            BinaryNode::new("iq")
                .attr("id", &request.attrs["id"])
                .attr("type", "result")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                        BinaryNode::new("collection")
                            .attr("name", "regular_high")
                            .attr("type", "error")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("error")
                                    .attr("code", "409")
                                    .attr("text", "conflict"),
                            ])),
                    ])),
                ]))
        };
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let mut keys = vec![];
            for attempt in 0..6 {
                let resync = peer.read().await;
                assert!(collection(&resync).child("patch").is_none(), "{attempt}");
                peer.send(unchanged(&resync, "regular_high")).await;
                let upload = peer.read().await;
                let Some(NodeContent::Bytes(bytes)) =
                    &collection(&upload).child("patch").unwrap().content
                else {
                    panic!("patch must be binary")
                };
                let patch = proto::SyncdPatch::decode(bytes.as_slice()).unwrap();
                keys.push(patch.key_id.unwrap().id.unwrap());
                if attempt == 0 {
                    // A newer key arrives while the upload is answered.
                    server_store
                        .set(&[KeyMutation::put(
                            "BAUG",
                            KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                                key_data: Some(vec![9; 32]),
                                ..Default::default()
                            }),
                        )])
                        .unwrap();
                    let mut creds = server_store.load_credentials().unwrap();
                    creds.my_app_state_key_id = Some("BAUG".into());
                    server_store.save_credentials(&creds).unwrap();
                }
                if attempt == 2 {
                    peer.result(&upload).await;
                } else {
                    peer.send(conflict(&upload)).await;
                }
            }
            assert_eq!(keys[0], [1, 2, 3]);
            assert!(keys[1..].iter().all(|key| key == &[4, 5, 6]), "{keys:?}");
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let jid = "200@s.whatsapp.net";
        let mute = || ChatModification::Mute(Some(1_900_000_000_000));
        socket.chat_modify(mute(), jid).await.unwrap();
        let conflicted = socket.chat_modify(mute(), jid).await.unwrap_err();
        assert_eq!(conflicted.status_code(), Some(409));
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master (`isContested`): after a 409, a re-sync that brings
/// another device's pin of the same chat fails the pin with 409 instead of
/// overwriting that newer decision.
#[tokio::test]
async fn a_pin_conflicting_with_another_devices_pin_of_the_chat_is_not_sent_again() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup(true).await;
        let server_store = store.clone();
        let jid = "200@s.whatsapp.net";
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let resync = peer.read().await;
            peer.send(unchanged(&resync, "regular_low")).await;
            let upload = peer.read().await;
            assert!(collection(&upload).child("patch").is_some());
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &upload.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                            BinaryNode::new("collection")
                                .attr("name", "regular_low")
                                .attr("type", "error")
                                .with_content(NodeContent::Children(vec![
                                    BinaryNode::new("error")
                                        .attr("code", "409")
                                        .attr("text", "conflict"),
                                ])),
                        ])),
                    ])),
            )
            .await;
            // Another device unpinned the chat meanwhile.
            let provider = KeyProvider::from_store(server_store);
            let other =
                app_state::chat_modification_patch(ChatModification::Pin(false), jid, 1).unwrap();
            let mut encoded =
                app_state::encode_patch(&other, "AQID", &app_state::new_lthash_state(), &provider)
                    .await
                    .unwrap();
            encoded.patch.version = Some(proto::SyncdVersion { version: Some(1) });
            let resync = peer.read().await;
            assert!(collection(&resync).child("patch").is_none());
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &resync.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                            BinaryNode::new("collection")
                                .attr("name", "regular_low")
                                .attr("has_more_patches", "false")
                                .with_content(NodeContent::Children(vec![
                                    BinaryNode::new("patch").with_content(NodeContent::Bytes(
                                        encoded.patch.encode_to_vec(),
                                    )),
                                ])),
                        ])),
                    ])),
            )
            .await;
            // No second upload: the probe comes next.
            let probe = peer.read().await;
            assert_eq!(probe.attrs["xmlns"], "probe", "{probe:?}");
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let contested = socket
            .chat_modify(ChatModification::Pin(true), jid)
            .await
            .unwrap_err();
        assert_eq!(contested.status_code(), Some(409));
        assert!(contested.to_string().contains("pinned"), "{contested}");
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .attr("xmlns", "probe"),
                None,
            )
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
