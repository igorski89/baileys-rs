#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, Credentials, KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    messages::{
        group_effects::{Author, Change, GroupEvent},
        own::UpsertKind,
    },
    proto::web_message_info::StubType,
    receipts,
    signal::direct,
    socket::{Config, Event, IdentityChange, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};
async fn setup(temp: &tempfile::TempDir) -> (TcpListener, Config, SqliteAuthStore) {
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
    let store = SqliteAuthStore::open(temp.path()).unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100:7@s.whatsapp.net".into(),
        lid: Some("900:7@lid".into()),
        ..Default::default()
    });
    creds.account_settings.unarchive_chats = true;
    store.save_credentials(&creds).unwrap();
    (listener, config, store)
}
fn notification(id: &str, from: &str, kind: &str, children: Vec<BinaryNode>) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("id", id)
        .attr("from", from)
        .attr("type", kind)
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(children))
}
fn nodes() -> Vec<BinaryNode> {
    let group = BinaryNode::new("group")
        .attr("id", "group")
        .attr("subject", "Created")
        .attr("creation", "1699999000")
        .attr("creator", "300@lid")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("participant").attr("jid", "300@lid"),
        ]));
    vec![
        notification(
            "CREATE",
            "group@g.us",
            "w:gp2",
            vec![BinaryNode::new("create").with_content(NodeContent::Children(vec![group]))],
        )
        .attr("participant", "300@lid")
        .attr("participant_pn", "300@s.whatsapp.net"),
        notification(
            "SUBJECT",
            "group@g.us",
            "w:gp2",
            vec![BinaryNode::new("subject").attr("subject", "Renamed")],
        )
        .attr("participant", "300@lid")
        .attr("offline", "1"),
        notification(
            "PICTURE",
            "200:3@s.whatsapp.net",
            "picture",
            vec![BinaryNode::new("set").attr("id", "PIC")],
        ),
        notification(
            "BLOCK",
            "100@s.whatsapp.net",
            "account_sync",
            vec![
                BinaryNode::new("blocklist").with_content(NodeContent::Children(vec![
                    BinaryNode::new("item")
                        .attr("jid", "200@s.whatsapp.net")
                        .attr("action", "block"),
                    BinaryNode::new("item")
                        .attr("jid", "201@lid")
                        .attr("action", "unblock"),
                ])),
            ],
        ),
        notification(
            "MODE",
            "100@s.whatsapp.net",
            "account_sync",
            vec![
                BinaryNode::new("disappearing_mode")
                    .attr("duration", "86400")
                    .attr("t", "1700000006"),
            ],
        ),
        // A suspension only updates the group's metadata (upstream 7.3.0).
        notification(
            "SUSPEND",
            "group@g.us",
            "w:gp2",
            vec![BinaryNode::new("suspended")],
        )
        .attr("participant", "300@lid"),
        // The source dereferences a missing child; the ACK is still sent.
        notification("BROKEN", "100@s.whatsapp.net", "account_sync", vec![]),
    ]
}
#[tokio::test]
async fn notifications_publish_effects_stub_messages_credentials_and_acks() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            // The offline subject change waits in the shared queue but is still acknowledged.
            let mut acked = vec![];
            for node in nodes() {
                peer.send(node.clone()).await;
                let ack = peer.read().await;
                assert_eq!(ack.tag, "ack");
                assert_eq!(ack.attrs["class"], "notification");
                assert_eq!(ack, receipts::acknowledgement(&node, None, None));
                acked.push(ack.attrs["id"].clone());
            }
            assert_eq!(
                acked,
                [
                    "CREATE", "SUBJECT", "PICTURE", "BLOCK", "MODE", "SUSPEND", "BROKEN"
                ]
            );
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let (mut chats, mut groups, mut stubs, mut pictures, mut blocks, mut mode) =
            (vec![], vec![], vec![], vec![], vec![], false);
        let mut effects = vec![];
        while !(chats.len() == 1
            && groups.len() == 1
            && stubs.len() == 2
            && pictures.len() == 1
            && blocks.len() == 2
            && effects.len() == 1
            && mode)
        {
            match events.recv().await.unwrap() {
                Event::ChatsUpserted(values) => chats.extend(values),
                Event::GroupsUpserted(values) => groups.extend(values),
                Event::MessagesUpserted(upsert) => {
                    assert_eq!(upsert.kind, UpsertKind::Append);
                    stubs.extend(upsert.messages);
                }
                Event::ContactsUpdated(values) => pictures.extend(
                    values
                        .into_iter()
                        .filter(|contact| contact.img_url.is_some()),
                ),
                Event::BlocklistUpdated { blocklist, add } => blocks.push((blocklist, add)),
                // The subject stub publishes its own change; keep the suspension.
                Event::GroupEffects(values) => effects.extend(values.into_iter().filter(|e| {
                    matches!(
                        e,
                        GroupEvent::Changed {
                            change: Change::Suspended(_),
                            ..
                        }
                    )
                })),
                Event::CredentialsUpdated => {
                    mode = store
                        .load_credentials()
                        .unwrap()
                        .account_settings
                        .default_disappearing_mode
                        .is_some()
                }
                _ => {}
            }
        }
        assert_eq!(chats[0].conversation.id, "group@g.us");
        assert_eq!(chats[0].conversation.name.as_deref(), Some("Created"));
        assert_eq!(
            chats[0].conversation.conversation_timestamp,
            Some(1699999000)
        );
        assert_eq!(groups[0].metadata.subject.as_deref(), Some("Created"));
        assert_eq!(groups[0].author.as_deref(), Some("300@lid"));
        assert_eq!(groups[0].author_pn.as_deref(), Some("300@s.whatsapp.net"));
        stubs.sort_by_key(|m| m.message_stub_type);
        assert_eq!(
            stubs[0].message_stub_type,
            Some(StubType::GroupCreate as i32)
        );
        assert_eq!(stubs[0].message_stub_parameters, ["Created"]);
        let key = stubs[0].key.as_ref().unwrap();
        assert_eq!(key.remote_jid.as_deref(), Some("group@g.us"));
        assert_eq!(key.id.as_deref(), Some("CREATE"));
        assert_eq!(key.participant.as_deref(), Some("300@lid"));
        assert_eq!(key.from_me, Some(false));
        assert_eq!(stubs[0].message_timestamp, Some(1700000000));
        assert_eq!(
            stubs[1].message_stub_type,
            Some(StubType::GroupChangeSubject as i32)
        );
        assert_eq!(stubs[1].message_stub_parameters, ["Renamed"]);
        assert_eq!(pictures[0].id, "200@s.whatsapp.net");
        assert_eq!(pictures[0].img_url, Some(Some("changed".into())));
        assert_eq!(
            blocks,
            [
                (vec![Some("200@s.whatsapp.net".to_string())], true),
                (vec![Some("201@lid".to_string())], false)
            ]
        );
        assert_eq!(
            effects,
            [GroupEvent::Changed {
                id: "group@g.us".into(),
                author: Author {
                    jid: Some("300@lid".into()),
                    pn: None,
                    username: None,
                },
                change: Change::Suspended(true),
            }]
        );
        // No stub message: the two above are the create and subject changes.
        assert_eq!(stubs.len(), 2);
        let settings = store.load_credentials().unwrap().account_settings.clone();
        assert!(settings.unarchive_chats);
        let saved = settings.default_disappearing_mode.unwrap();
        assert_eq!(saved.ephemeral_expiration, Some(86400));
        assert_eq!(saved.ephemeral_setting_timestamp, Some(1700000006));
        done_rx.await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn disabled_notifications_stay_raw_until_dispatched_manually() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, mut config, store) = setup(&temp).await;
        config.process_notifications = false;
        let node = nodes().remove(2);
        let sent = node.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send(sent.clone()).await;
            assert_eq!(
                peer.read().await,
                receipts::acknowledgement(&sent, None, None)
            );
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let raw = loop {
            match events.recv().await.unwrap() {
                Event::Node(raw) if raw.tag == "notification" => break raw,
                Event::ContactsUpdated(_) => panic!("disabled notification was processed"),
                _ => {}
            }
        };
        assert_eq!(raw, node);
        assert!(socket.handle_notification(&raw).await.unwrap());
        assert!(
            !socket
                .handle_notification(&BinaryNode::new("notification").attr("type", "unknown"))
                .await
                .unwrap()
        );
        loop {
            if let Event::ContactsUpdated(values) = events.recv().await.unwrap() {
                assert_eq!(values[0].img_url, Some(Some("changed".into())));
                break;
            }
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn removed_devices_delete_their_sessions_before_acknowledgement() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let ids = ["200.1".to_string(), "200.2".to_string()];
        store
            .set(&[
                KeyMutation::put("200.1", KeyValue::Session(serde_json::json!({}))),
                KeyMutation::put("200.2", KeyValue::Session(serde_json::json!({}))),
            ])
            .unwrap();
        let node = notification(
            "DEVICES",
            "200@s.whatsapp.net",
            "devices",
            vec![
                BinaryNode::new("remove")
                    .attr("device_hash", "HASH")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("device").attr("jid", "200:1@s.whatsapp.net"),
                    ])),
            ],
        );
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send(node.clone()).await;
            assert_eq!(
                peer.read().await,
                receipts::acknowledgement(&node, None, None)
            );
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        done_rx.await.unwrap();
        let remaining = store.get(KeyCategory::Session, &ids).unwrap();
        assert_eq!(remaining.keys().collect::<Vec<_>>(), ["200.2"]);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
fn encrypt(id: &str, from: &str, children: Vec<BinaryNode>) -> BinaryNode {
    notification(id, from, "encrypt", children)
}
/// Upstream 7.2.0 (#3011, #3012): any `<count>` uploads a full batch on its
/// own, so the ack does not wait for it; without a count nothing is uploaded.
#[tokio::test]
async fn prekey_count_notifications_are_acked_while_a_full_batch_uploads() {
    timeout(Duration::from_secs(20), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let before = store.load_credentials().unwrap().next_pre_key_id;
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let node = encrypt("MISSING", "@s.whatsapp.net", vec![]);
            peer.send(node.clone()).await;
            assert_eq!(
                peer.read().await,
                receipts::acknowledgement(&node, None, None)
            );
            // The value is not read: the server decides when the pool is low.
            let count = |value: &str| vec![BinaryNode::new("count").attr("value", value)];
            let plenty = encrypt("PLENTY", "@s.whatsapp.net", count("500"));
            peer.send(plenty.clone()).await;
            let mut upload = None;
            let mut acked = false;
            while upload.is_none() || !acked {
                let node = peer.read().await;
                if node.tag == "iq" {
                    assert!(upload.replace(node).is_none());
                } else {
                    assert_eq!(node, receipts::acknowledgement(&plenty, None, None));
                    acked = true;
                }
            }
            let upload = upload.unwrap();
            assert_eq!(upload.attrs["xmlns"], "encrypt");
            assert_eq!(upload.attrs["type"], "set");
            assert_eq!(upload.child("list").unwrap().all_children().len(), 812);
            assert!(upload.child("skey").is_some());
            // While it is in flight, the same notice and another one are acked
            // and start no second upload.
            for id in ["PLENTY", "LOW"] {
                let node = encrypt(id, "@s.whatsapp.net", count("4"));
                peer.send(node.clone()).await;
                assert_eq!(
                    peer.read().await,
                    receipts::acknowledgement(&node, None, None)
                );
            }
            peer.result(&upload).await;
            assert!(
                timeout(Duration::from_millis(300), peer.read())
                    .await
                    .is_err()
            );
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        done_rx.await.unwrap();
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.next_pre_key_id, before + 812);
        assert_eq!(creds.first_unuploaded_pre_key_id, before + 812);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn identity_changes_follow_original_skip_rules_and_refresh_open_sessions() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, mut config, store) = setup(&temp).await;
        config.process_notifications = false;
        // An offline change deletes the session first (upstream master
        // #3298), so it reports `SkippedNoSession`; the session is put back
        // for the refresh after the debounce.
        let peer_creds = Credentials::generate().unwrap();
        let peer_bundle = direct::Bundle {
            registration_id: peer_creds.registration_id.into(),
            identity: crypto::signal_public_key(&peer_creds.signed_identity_key.public)
                .unwrap()
                .to_vec(),
            signed: direct::PublicPreKey {
                id: peer_creds.signed_pre_key.key_id,
                public: crypto::signal_public_key(&peer_creds.signed_pre_key.key_pair.public)
                    .unwrap()
                    .to_vec(),
            },
            signature: peer_creds.signed_pre_key.signature.clone(),
            pre_key: None,
        };
        direct::Repository::new(store.clone())
            .inject_session("200@lid", &peer_bundle)
            .unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "900:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            // The forced refresh requests the changed contact's key bundle.
            let mut query = peer.read().await;
            if query.child("usync").is_some() {
                // Background PN alias lookup; an empty result leaves the address unchanged.
                peer.result(&query).await;
                query = peer.read().await;
            }
            assert_eq!(query.attrs["xmlns"], "encrypt");
            let user = &query.child("key").unwrap().all_children()[0];
            assert_eq!(user.attrs["jid"], "200@lid");
            assert_eq!(user.attrs["reason"], "identity");
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &query.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error")
                            .attr("code", "500")
                            .attr("text", "unavailable"),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let identity = || vec![BinaryNode::new("identity")];
        let mut missing_from = encrypt("I0", "", identity());
        missing_from.attrs.shift_remove("from");
        for (node, expected) in [
            (missing_from, IdentityChange::InvalidNotification),
            (
                encrypt("I1", "", identity()),
                IdentityChange::InvalidNotification,
            ),
            (
                encrypt("I2", "200@s.whatsapp.net", vec![]),
                IdentityChange::NoIdentityNode,
            ),
            (
                encrypt("I3", "200:4@s.whatsapp.net", identity()),
                IdentityChange::SkippedCompanionDevice(4),
            ),
            (
                encrypt("I4", "100@s.whatsapp.net", identity()),
                IdentityChange::SkippedSelfPrimary,
            ),
            (
                encrypt("I5", "900@lid", identity()),
                IdentityChange::SkippedSelfPrimary,
            ),
            // Upstream master #3581: a contact LID with our number's digits and
            // a number with our LID's digits are not our own primary.
            (
                encrypt("I5a", "100@lid", identity()),
                IdentityChange::SkippedNoSession,
            ),
            (
                encrypt("I5b", "900@s.whatsapp.net", identity()),
                IdentityChange::SkippedNoSession,
            ),
            (
                encrypt("I6", "300@s.whatsapp.net", identity()),
                IdentityChange::SkippedNoSession,
            ),
            (
                encrypt("I7", "300@s.whatsapp.net", identity()),
                IdentityChange::Debounced,
            ),
            (
                encrypt("I8", "200@lid", identity()).attr("offline", "1"),
                IdentityChange::SkippedNoSession,
            ),
            (
                encrypt("I9", "200@lid", identity()),
                IdentityChange::Debounced,
            ),
        ] {
            assert_eq!(
                socket.handle_identity_change(&node).await.unwrap(),
                expected,
                "{node:?}"
            );
        }
        // The debounce entry lasts five seconds, as upstream's NodeCache TTL.
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(5001)).await;
        tokio::time::resume();
        direct::Repository::new(store.clone())
            .inject_session("200@lid", &peer_bundle)
            .unwrap();
        assert_eq!(
            socket
                .handle_identity_change(&encrypt("I10", "200@lid", identity()))
                .await
                .unwrap(),
            IdentityChange::SessionRefreshFailed
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn privacy_token_notifications_store_tokens_under_the_sender_lid() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let node = notification(
            "TOKEN",
            "200@s.whatsapp.net",
            "privacy_token",
            vec![
                BinaryNode::new("tokens").with_content(NodeContent::Children(vec![
                    BinaryNode::new("token")
                        .attr("type", "trusted_contact")
                        .attr("t", "1700000000")
                        .with_content(NodeContent::Bytes(vec![1, 2, 3])),
                ])),
            ],
        )
        .attr("sender_lid", "2000:3@lid");
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send(node.clone()).await;
            assert_eq!(
                peer.read().await,
                receipts::acknowledgement(&node, None, None)
            );
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        done_rx.await.unwrap();
        let stored = store
            .get(KeyCategory::Tctoken, &["2000@lid".to_string()])
            .unwrap();
        let Some(KeyValue::Tctoken(entry)) = stored.get("2000@lid") else {
            panic!("token was not stored under the sender LID")
        };
        assert_eq!(entry.token, [1, 2, 3]);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn errored_message_acks_mark_messages_failed_and_recover_missing_tokens() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let ack = |id: &str| {
                BinaryNode::new("ack")
                    .attr("id", id)
                    .attr("class", "message")
                    .attr("from", "200@lid")
            };
            peer.send(ack("FINE")).await;
            peer.send(ack("OTHER").attr("class", "receipt").attr("error", "500"))
                .await;
            peer.send(ack("INVALID").attr("error", "479")).await;
            // Two restricted acks for one chat start a single token issuance.
            peer.send(ack("RESTRICTED").attr("error", "463")).await;
            peer.send(ack("AGAIN").attr("error", "463")).await;
            // Upstream #3272: a 463 also fetches the reach-out timelock
            // again, once for both; its empty answer reports nothing.
            let (mut issue, mut mex) = (peer.read().await, peer.read().await);
            if issue.attrs["xmlns"] != "privacy" {
                std::mem::swap(&mut issue, &mut mex);
            }
            assert_eq!(mex.attrs["xmlns"], "w:mex");
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &mex.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("result").with_content(NodeContent::Bytes(
                            br#"{"data":{"xwa2_fetch_account_reachout_timelock":null}}"#.to_vec(),
                        )),
                    ])),
            )
            .await;
            assert_eq!(issue.attrs["xmlns"], "privacy");
            let token = &issue.child("tokens").unwrap().all_children()[0];
            assert_eq!(token.attrs["jid"], "200@lid");
            assert_eq!(token.attrs["type"], "trusted_contact");
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &issue.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("tokens").with_content(NodeContent::Children(vec![
                            BinaryNode::new("token")
                                .attr("jid", "200@lid")
                                .attr("type", "trusted_contact")
                                .attr("t", "1700000000")
                                .with_content(NodeContent::Bytes(vec![9, 9])),
                        ])),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut updates = vec![];
        while updates.len() < 3 {
            match events.recv().await.unwrap() {
                Event::MessageUpdates(values) => updates.extend(values),
                Event::ReachoutTimelockUpdated(state) => panic!("{state:?}"),
                _ => {}
            }
        }
        updates.sort_by_key(|u| u.key.id.clone());
        let summary: Vec<_> = updates
            .iter()
            .map(|u| {
                assert_eq!(u.key.from_me, Some(true));
                assert_eq!(u.key.remote_jid.as_deref(), Some("200@lid"));
                assert_eq!(u.info.status, Some(0));
                (
                    u.key.id.clone().unwrap(),
                    u.info.message_stub_parameters.clone(),
                )
            })
            .collect();
        let restricted = vec![
            "463".to_string(),
            "Your account has been restricted".to_string(),
        ];
        assert_eq!(
            summary,
            [
                ("AGAIN".to_string(), restricted.clone()),
                ("INVALID".to_string(), vec!["479".to_string()]),
                ("RESTRICTED".to_string(), restricted),
            ]
        );
        // The recovered token is stored for the chat once the issuance reply arrives.
        loop {
            let stored = store
                .get(KeyCategory::Tctoken, &["200@lid".to_string()])
                .unwrap();
            if let Some(KeyValue::Tctoken(entry)) = stored.get("200@lid") {
                assert_eq!(entry.token, [9, 9]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        while let Ok(event) = timeout(Duration::from_millis(200), events.recv()).await {
            assert!(
                !matches!(event, Ok(Event::ReachoutTimelockUpdated(_))),
                "an empty timelock answer is no lifted restriction"
            );
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn notifications_of_unhandled_types_are_still_acknowledged() {
    // Upstream's handleNotification acks every notification in its finally,
    // whatever processNotification made of it. Unacked ones are redelivered.
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for node in [
                notification(
                    "STATUS",
                    "200@s.whatsapp.net",
                    "status",
                    vec![BinaryNode::new("set").with_content(NodeContent::Bytes(b"hi".to_vec()))],
                ),
                notification(
                    "CONTACTS",
                    "100@s.whatsapp.net",
                    "contacts",
                    vec![BinaryNode::new("update").attr("jid", "200@s.whatsapp.net")],
                ),
            ] {
                peer.send(node.clone()).await;
                let ack = timeout(Duration::from_secs(2), peer.read())
                    .await
                    .expect("no ack");
                assert_eq!(ack, receipts::acknowledgement(&node, None, None));
            }
        });
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.0 (#3021), cases of its `picture-notification.test.ts`: the
/// chat whose picture changed is named by the child, not by the sender.
#[tokio::test]
async fn picture_notifications_name_the_changed_chat() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, mut config, store) = setup(&temp).await;
        config.should_ignore_jid =
            baileys_rs::socket::presence::IgnoreJid::new(|jid| jid == "400@lid");
        let picture = |from: &str, tag: &str, attrs: &[(&str, &str)]| {
            let mut child = BinaryNode::new(tag);
            for (name, value) in attrs {
                child = child.attr(*name, *value);
            }
            notification("P", from, "picture", vec![child])
        };
        let group = "120363000000000001@g.us";
        let cases = [
            (
                picture("300@lid", "set", &[("jid", "200@lid"), ("id", "1")]),
                Some(("200@lid", "changed")),
                0,
            ),
            (
                picture("300@lid", "delete", &[("jid", "200@lid")]),
                Some(("200@lid", "removed")),
                0,
            ),
            (
                // Upstream #3535: a hash-only child is no change of the sender's.
                picture("200@lid", "set", &[("hash", "RdSV"), ("id", "1")]),
                None,
                0,
            ),
            (
                picture("@s.whatsapp.net", "request", &[("jid", "200@lid")]),
                None,
                0,
            ),
            (
                picture("300@lid", "set_avatar", &[("jid", "200@lid")]),
                None,
                0,
            ),
            (
                picture("300@lid", "set", &[("jid", "400@lid"), ("id", "1")]),
                None,
                0,
            ),
            (picture(group, "request", &[("jid", group)]), None, 0),
            (
                picture(
                    group,
                    "set",
                    &[("jid", group), ("id", "1"), ("author", "300@lid")],
                ),
                Some((group, "changed")),
                1,
            ),
        ];
        let count = cases.len();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for _ in 0..count {
                assert_eq!(peer.read().await.tag, "ack");
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        for (node, expected, stubs) in cases {
            while events.try_recv().is_ok() {}
            socket.buffer_events();
            assert!(socket.handle_notification(&node).await.unwrap());
            socket.flush_events().unwrap();
            let (mut updates, mut upserts) = (vec![], 0);
            while let Ok(event) = events.try_recv() {
                match event {
                    Event::ContactsUpdated(contacts) => updates.extend(
                        contacts
                            .into_iter()
                            .map(|contact| (contact.id, contact.img_url.flatten().unwrap())),
                    ),
                    Event::MessagesUpserted(_) => upserts += 1,
                    _ => {}
                }
            }
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(id, change)| (id.to_owned(), change.to_owned()))
                .collect();
            assert_eq!((updates, upserts), (expected, stubs), "{node:?}");
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// A group's admin-reports setting (upstream 7.3.0, 2b2a63ca): the
/// notification is acked and becomes a `groups.update`. A suspension
/// follows as a marker.
#[tokio::test]
async fn admin_reports_setting_changes_are_emitted() {
    {
        timeout(Duration::from_secs(10), async {
            let temp = tempfile::tempdir().unwrap();
            let (listener, config, store) = setup(&temp).await;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                assert!(peer.read().await.child("unified_session").is_some());
                for node in [
                    notification(
                        "REPORTS",
                        "group@g.us",
                        "w:gp2",
                        vec![BinaryNode::new("allow_admin_reports")],
                    )
                    .attr("participant", "300@lid")
                    .attr("participant_pn", "300@s.whatsapp.net"),
                    notification(
                        "SUSPEND",
                        "group@g.us",
                        "w:gp2",
                        vec![BinaryNode::new("suspended")],
                    ),
                ] {
                    peer.send(node.clone()).await;
                    let ack = timeout(Duration::from_secs(2), peer.read())
                        .await
                        .expect("no ack");
                    assert_eq!(ack, receipts::acknowledgement(&node, None, None));
                }
            });
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let mut changes = vec![];
            while changes.last() != Some(&Change::Suspended(true)) {
                if let Event::GroupEffects(effects) = events.recv().await.unwrap() {
                    for effect in effects {
                        if let GroupEvent::Changed { id, author, change } = effect {
                            assert_eq!(id, "group@g.us");
                            if change == Change::AllowAdminReports(true) {
                                assert_eq!(
                                    author,
                                    Author {
                                        jid: Some("300@lid".into()),
                                        pn: Some("300@s.whatsapp.net".into()),
                                        username: None,
                                    }
                                );
                            }
                            changes.push(change);
                        }
                    }
                }
            }
            assert_eq!(
                changes,
                [Change::AllowAdminReports(true), Change::Suspended(true)]
            );
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}
/// Upstream v7.4.0 (#3395): every action of a `w:gp2` notification is
/// handled in order; a malformed one is logged and its siblings still run.
/// The first stub keeps the wire id, later ones get `-1`, `-2`, and a stub
/// keeps its runtime key (`participantAlt`, `addressingMode`).
#[tokio::test]
async fn every_action_of_a_group_notification_is_handled_in_order() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let node = notification(
            "MULTI",
            "group@g.us",
            "w:gp2",
            vec![
                BinaryNode::new("create"),
                BinaryNode::new("add").with_content(NodeContent::Children(vec![
                    BinaryNode::new("participant").attr("jid", "400@lid"),
                ])),
                BinaryNode::new("reports"),
                BinaryNode::new("subject").attr("subject", "S"),
            ],
        )
        .attr("participant", "300@lid")
        .attr("participant_pn", "300@s.whatsapp.net");
        let sent = node.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send(sent.clone()).await;
            let ack = timeout(Duration::from_secs(2), peer.read())
                .await
                .expect("no ack");
            assert_eq!(ack, receipts::acknowledgement(&sent, None, None));
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut seen: Vec<String> = vec![];
        while seen.len() < 3 {
            match events.recv().await.unwrap() {
                Event::MessagesUpserted(upsert) => {
                    for (i, message) in upsert.messages.iter().enumerate() {
                        let key = message.key.as_ref().unwrap();
                        let metadata = upsert.metadata_for(i).unwrap();
                        assert_eq!(
                            metadata.key_metadata.participant_alt.as_deref(),
                            Some("300@s.whatsapp.net")
                        );
                        assert_eq!(metadata.key_metadata.addressing_mode, "lid");
                        seen.push(format!(
                            "{}:{}",
                            key.id.as_deref().unwrap(),
                            message.message_stub_type.unwrap()
                        ));
                    }
                }
                Event::GroupEffects(effects) => {
                    for effect in effects {
                        if let GroupEvent::AdminReport { id, .. } = effect {
                            assert_eq!(id, "group@g.us");
                            seen.push("report".into());
                        }
                    }
                }
                _ => {}
            }
        }
        use baileys_rs::proto::web_message_info::StubType;
        // As upstream: an online notification runs inside the event buffer
        // (`processNodeWithBuffer`), which holds `messages.upsert` until the
        // node is done while `group.admin-report` isn't buffered, so the
        // report comes first and the stubs follow in order.
        assert_eq!(
            seen,
            [
                "report".to_owned(),
                format!("MULTI:{}", StubType::GroupParticipantAdd as i32),
                format!("MULTI-1:{}", StubType::GroupChangeSubject as i32),
            ]
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream master #3450 ("lets a request of the server wait too"): during
/// the pause after an upload without a confirmation, a `<count>` is acked
/// and uploads nothing.
#[tokio::test]
async fn a_prekey_count_during_the_upload_pause_uploads_nothing() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let mut creds = store.load_credentials().unwrap();
        let now = baileys_rs::prekeys::now_seconds();
        creds.pending_pre_key_upload = Some(baileys_rs::prekeys::PendingPreKeyUpload {
            since: Some(now - 60),
            sent_at: Some(now - 60),
        });
        store.save_credentials(&creds).unwrap();
        let before = creds.next_pre_key_id;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let node = encrypt(
                "LOW",
                "@s.whatsapp.net",
                vec![BinaryNode::new("count").attr("value", "4")],
            );
            peer.send(node.clone()).await;
            assert_eq!(
                peer.read().await,
                receipts::acknowledgement(&node, None, None)
            );
            assert!(
                timeout(Duration::from_millis(300), peer.read())
                    .await
                    .is_err()
            );
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(store.load_credentials().unwrap().next_pre_key_id, before);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

fn mapping_rows(store: &SqliteAuthStore) -> serde_json::Map<String, serde_json::Value> {
    let ids = store
        .transaction(|tx| tx.key_ids(KeyCategory::LidMapping))
        .unwrap();
    store
        .get(KeyCategory::LidMapping, &ids)
        .unwrap()
        .into_iter()
        .map(|(id, value)| match value {
            KeyValue::LidMapping(user) => (id, serde_json::json!(user)),
            _ => unreachable!(),
        })
        .collect()
}

/// Upstream v7.4.0 (#3397): a number change stores its pairs against the real
/// store, so a LID that stayed the same ends with the new number only; a copy
/// of it is acked and not published again; `modify` on the account timer
/// asks for it without holding up the ack; a refused login says why before
/// the close.
#[tokio::test]
async fn number_changes_the_account_timer_and_login_failures() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let (listener, config, store) = setup(&temp).await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let change = |id: &str, old: &str, new: &str| {
                notification(
                    id,
                    "s.whatsapp.net",
                    "contacts",
                    vec![
                        BinaryNode::new("modify")
                            .attr("old", old)
                            .attr("new", new)
                            .attr("old_lid", "201@lid")
                            .attr("new_lid", "201@lid"),
                    ],
                )
            };
            for node in [
                change(
                    "C1",
                    "15550000001@s.whatsapp.net",
                    "15550000002@s.whatsapp.net",
                ),
                change(
                    "C2",
                    "15550000002@s.whatsapp.net",
                    "15550000003@s.whatsapp.net",
                ),
                change(
                    "C3",
                    "15550000002@s.whatsapp.net",
                    "15550000003@s.whatsapp.net",
                ),
            ] {
                peer.send(node.clone()).await;
                assert_eq!(
                    peer.read().await,
                    receipts::acknowledgement(&node, None, None)
                );
            }
            let timer = notification(
                "T",
                "s.whatsapp.net",
                "account_sync",
                vec![BinaryNode::new("disappearing_mode").attr("action", "modify")],
            );
            peer.send(timer.clone()).await;
            // The ack comes first; the question for the timer after it.
            assert_eq!(
                peer.read().await,
                receipts::acknowledgement(&timer, None, None)
            );
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "disappearing_mode");
            assert_eq!(query.attrs["type"], "get");
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", query.attrs["id"].clone())
                    .attr("type", "result")
                    .attr("from", "s.whatsapp.net")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("disappearing_mode")
                            .attr("duration", "604800")
                            .attr("t", "1700000100"),
                    ])),
            )
            .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            peer.send(
                BinaryNode::new("failure")
                    .attr("reason", "402")
                    .attr("expire", "60")
                    .attr("code", "7"),
            )
            .await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut changes = vec![];
        let mut failure = None;
        loop {
            match events.recv().await.unwrap() {
                Event::ContactsNumberChanged(change) => changes.push(change.new_jid),
                Event::LoginFailed(value) => failure = Some(value),
                Event::Connection(baileys_rs::socket::ConnectionState::Closed { code, .. }) => {
                    assert_eq!(code, 402);
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(
            changes,
            ["15550000002@s.whatsapp.net", "15550000003@s.whatsapp.net"]
        );
        let rows = mapping_rows(&store);
        assert_eq!(rows.get("15550000003"), Some(&serde_json::json!("201")));
        assert_eq!(
            rows.get("201_reverse"),
            Some(&serde_json::json!("15550000003"))
        );
        assert!(!rows.contains_key("15550000001"), "{rows:?}");
        assert!(!rows.contains_key("15550000002"), "{rows:?}");
        let failure = failure.expect("no login failure before the close");
        assert_eq!(
            failure.kind,
            baileys_rs::account_notifications::LoginFailureKind::TemporarilyBanned
        );
        assert_eq!(failure.code.as_deref(), Some("7"));
        assert!(failure.expires_at_ms.is_some());
        let mode = store
            .load_credentials()
            .unwrap()
            .account_settings
            .default_disappearing_mode
            .clone()
            .unwrap();
        assert_eq!(mode.ephemeral_expiration, Some(604800));
        assert_eq!(mode.ephemeral_setting_timestamp, Some(1700000100));
        server.await.unwrap();
    })
    .await
    .unwrap();
}
