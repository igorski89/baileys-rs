#[path = "support/socket_peer.rs"]
#[allow(dead_code)]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, KeyCategory, KeyStore, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    history, messages, proto,
    socket::{Config, Event, Socket, initial_sync::Phase},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
fn store(counter: u32) -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100@s.whatsapp.net".into(),
        ..Default::default()
    });
    creds.account_sync_counter = counter;
    store.save_credentials(&creds).unwrap();
    store
}
async fn setup() -> (TcpListener, Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        keep_alive_interval: Duration::from_secs(3600),
        query_timeout: Duration::from_secs(2),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        ..Default::default()
    };
    (listener, config)
}
fn envelope(sync_type: Option<i32>) -> messages::Envelope {
    messages::Envelope {
        message: proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some("100@s.whatsapp.net".into()),
                id: Some("HISTORY".into()),
                from_me: Some(true),
                participant: None,
            }),
            message: Some(match sync_type {
                Some(sync_type) => proto::Message {
                    protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                        r#type: Some(5),
                        history_sync_notification: Some(proto::message::HistorySyncNotification {
                            sync_type: Some(sync_type),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                None => proto::Message {
                    conversation: Some("held until initial sync".into()),
                    ..Default::default()
                },
            }),
            message_timestamp: Some(10),
            ..Default::default()
        },
        key_metadata: Default::default(),
        category: None,
        retry_count: None,
        author: "100@s.whatsapp.net".into(),
        sender: "100@s.whatsapp.net".into(),
        protobuf: false,
        status: Default::default(),
    }
}
async fn pending(events: &mut tokio::sync::broadcast::Receiver<Event>) {
    loop {
        if matches!(events.recv().await.unwrap(), Event::PendingNotifications) {
            break;
        }
    }
}
async fn counter_updated(
    events: &mut tokio::sync::broadcast::Receiver<Event>,
    store: &SqliteAuthStore,
) {
    loop {
        if matches!(events.recv().await.unwrap(), Event::CredentialsUpdated)
            && store.load_credentials().unwrap().account_sync_counter == 1
        {
            break;
        }
    }
}
#[tokio::test]
async fn pending_notifications_wait_skip_reconnect_timeout_and_persist_account_counter() {
    timeout(Duration::from_secs(60), async {
        for mode in ["disabled", "reconnect", "timeout", "skip"] {
            let auth = store(u32::from(mode == "reconnect"));
            let (listener, mut config) = setup().await;
            config.history_policy = history::Policy::new(move |n| {
                mode != "disabled" && (mode != "skip" || n.sync_type == Some(3))
            });
            // Upstream master #3273: a first login without history syncs
            // every collection in the background.
            let (asked, mut collections) = tokio::sync::mpsc::unbounded_channel();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(
                    BinaryNode::new("ib")
                        .with_content(NodeContent::Children(vec![BinaryNode::new("offline")])),
                )
                .await;
                loop {
                    let node = peer.read().await;
                    if node.tag == "iq"
                        && node
                            .attrs
                            .get("xmlns")
                            .is_some_and(|x| x == "w:sync:app:state")
                    {
                        let name = node
                            .child("sync")
                            .unwrap()
                            .child("collection")
                            .unwrap()
                            .attrs["name"]
                            .clone();
                        let _ = asked.send(name);
                        peer.send(sync_reply(&node, None)).await;
                    }
                }
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            pending(&mut events).await;
            if mode == "disabled" || mode == "reconnect" {
                assert_eq!(socket.initial_sync_phase(), Phase::Online);
                timeout(Duration::from_secs(1), async {
                    while socket.is_buffering_events() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            } else if mode == "skip" {
                assert_eq!(socket.initial_sync_phase(), Phase::AwaitingInitialSync);
                // Upstream master #3286: answers to our own requests (on demand,
                // recent conversations) are not the initial sync.
                for on_demand in [6, 9] {
                    socket
                        .upsert_message(
                            &envelope(Some(on_demand)),
                            messages::own::UpsertKind::Notify,
                        )
                        .await
                        .unwrap();
                    assert_eq!(socket.initial_sync_phase(), Phase::AwaitingInitialSync);
                }
                socket
                    .upsert_message(&envelope(Some(2)), messages::own::UpsertKind::Notify)
                    .await
                    .unwrap();
                assert_eq!(socket.initial_sync_phase(), Phase::Online);
                assert!(!socket.is_buffering_events());
            } else {
                assert_eq!(socket.initial_sync_phase(), Phase::AwaitingInitialSync);
                socket
                    .upsert_message(&envelope(None), messages::own::UpsertKind::Notify)
                    .await
                    .unwrap();
                assert!(socket.is_buffering_events());
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(19)).await;
                tokio::task::yield_now().await;
                assert_eq!(socket.initial_sync_phase(), Phase::AwaitingInitialSync);
                assert_eq!(auth.load_credentials().unwrap().account_sync_counter, 0);
                tokio::time::advance(Duration::from_millis(1100)).await;
                tokio::task::yield_now().await;
                tokio::time::resume();
                counter_updated(&mut events, &auth).await;
                assert_eq!(socket.initial_sync_phase(), Phase::Online);
                assert!(!socket.is_buffering_events());
            }
            if mode == "disabled" || mode == "skip" {
                counter_updated(&mut events, &auth).await;
            }
            // Every first login now counts its sync, once it is complete.
            assert_eq!(auth.load_credentials().unwrap().account_sync_counter, 1);
            let mut names = vec![];
            while let Ok(name) = collections.try_recv() {
                names.push(name);
            }
            names.sort();
            if mode == "reconnect" {
                assert!(names.is_empty(), "{names:?}");
            } else {
                assert_eq!(
                    names,
                    [
                        "critical_block",
                        "critical_unblock_low",
                        "regular",
                        "regular_high",
                        "regular_low"
                    ],
                    "{mode}"
                );
            }
            socket.close().await.unwrap();
            assert_eq!(socket.initial_sync_phase(), Phase::Connecting);
            server.abort();
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn history_and_five_collection_startup_run_concurrently_and_other_task_survives_errors() {
    timeout(Duration::from_secs(15),async {
        for mode in ["success","history_error","sync_error"] {
            // "sync_error" now behaves as "success": a collection that fails is
            // retried, then given up, and the startup still goes online.
            let auth=store(0);let(listener,mut config)=setup().await;
            let (download_entered,download_seen)=oneshot::channel();let entered=Arc::new(Mutex::new(Some(download_entered)));
            let (download_release,download_wait)=oneshot::channel::<bool>();let wait=Arc::new(Mutex::new(Some(download_wait)));
            config.history_downloader=Some(history::Downloader::new(move |_| {let entered=entered.clone();let wait=wait.clone();async move {
                let received=wait.lock().unwrap().take().unwrap();entered.lock().unwrap().take().unwrap().send(()).unwrap();
                if !received.await.unwrap(){return Err(history::Error::Input("synthetic history error"));}
                Ok(proto::HistorySync {sync_type:0,..Default::default()})
            }}));
            let (query_entered,query_seen)=oneshot::channel();let (query_release,query_wait)=oneshot::channel();
            let server=tokio::spawn(async move {
                let mut peer=Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("ib").with_content(NodeContent::Children(vec![BinaryNode::new("offline")]))).await;
                // Upstream 7.2.2: one IQ per collection, in this order, each from a snapshot.
                let mut release=Some(query_wait);let mut entered=Some(query_entered);
                for name in ["critical_block","critical_unblock_low","regular_high","regular_low","regular"] {
                    // With "sync_error" the first collection fails twice and is given up.
                    let failures=if mode=="sync_error"&&name=="critical_block" {2} else {0};
                    for _ in 0..failures.max(1) {
                        let request=peer.read().await;assert_eq!(request.attrs["xmlns"],"w:sync:app:state");
                        let collections=request.child("sync").unwrap().all_children();
                        assert_eq!(collections.iter().map(|c|c.attrs["name"].as_str()).collect::<Vec<_>>(),[name]);
                        assert!(collections.iter().all(|c|c.attrs["version"]=="0"&&c.attrs["return_snapshot"]=="true"));
                        if let Some(entered)=entered.take(){entered.send(()).unwrap();release.take().unwrap().await.unwrap();}
                        let response=if failures>0 {BinaryNode::new("iq").attr("type","error").attr("id",request.attrs["id"].clone()).with_content(NodeContent::Children(vec![BinaryNode::new("error").attr("code","500")]))}
                        else {BinaryNode::new("iq").attr("type","result").attr("id",request.attrs["id"].clone()).with_content(NodeContent::Children(vec![BinaryNode::new("sync").with_content(NodeContent::Children(vec![BinaryNode::new("collection").attr("name",name).attr("version","0")]))]))};
                        peer.send(response).await;
                    }
                }
                peer.closed().await;
            });
            let(socket,mut events)=Socket::connect(config,auth.clone()).await.unwrap();pending(&mut events).await;
            let history=envelope(Some(0));let mut operation=Box::pin(socket.upsert_message(&history,messages::own::UpsertKind::Notify));
            tokio::select!{result=&mut operation=>panic!("startup completed too early {result:?}"),_=async {query_seen.await.unwrap();download_seen.await.unwrap();}=>()}
            assert_eq!(socket.initial_sync_phase(),Phase::Syncing);assert!(socket.is_buffering_events());
            if mode=="history_error" {
                download_release.send(false).unwrap();assert!(operation.await.is_err());
                assert_eq!(socket.initial_sync_phase(),Phase::Syncing);query_release.send(()).unwrap();
                counter_updated(&mut events,&auth).await;assert_eq!(socket.initial_sync_phase(),Phase::Online);
            }else {
                query_release.send(()).unwrap();
                tokio::select!{result=&mut operation=>panic!("download completed too early {result:?}"),_=counter_updated(&mut events,&auth)=>()}
                assert_eq!(socket.initial_sync_phase(),Phase::Online);assert!(!socket.is_buffering_events());
                download_release.send(true).unwrap();operation.await.unwrap();
                loop{if let Event::MessagingHistorySet(set)=events.recv().await.unwrap(){assert_eq!(set.is_latest,Some(true));break;}}
            }
            socket.close().await.unwrap();server.await.unwrap();
        }
    }).await.unwrap();
}
fn sync_reply(request: &BinaryNode, patch: Option<Vec<u8>>) -> BinaryNode {
    let wanted = request.child("sync").unwrap().child("collection").unwrap();
    let mut collection = BinaryNode::new("collection")
        .attr("name", wanted.attrs["name"].clone())
        .attr("version", "0");
    if let Some(patch) = patch {
        collection = collection.with_content(NodeContent::Children(vec![
            BinaryNode::new("patches").with_content(NodeContent::Children(vec![
                BinaryNode::new("patch").with_content(NodeContent::Bytes(patch)),
            ])),
        ]));
    }
    BinaryNode::new("iq")
        .attr("type", "result")
        .attr("id", request.attrs["id"].clone())
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("sync").with_content(NodeContent::Children(vec![collection])),
        ]))
}
/// A startup sync whose connection ends does not go online (upstream 7.2.2).
/// "key": a key shared while the history message is still being handled waits
/// for it (messages are handled one at a time), and then resyncs the
/// collection the sync had to block. "key_mid_sync": once a failed history
/// download has ended that message, a key arrives during the sync; as
/// upstream, its handler only unblocks the collection, and the key's message
/// runs the startup sync again.
#[tokio::test]
async fn startup_sync_stops_with_the_connection_and_a_key_unblocks_or_resyncs() {
    use prost::Message as _;
    timeout(Duration::from_secs(20), async {
        for mode in ["key", "key_mid_sync", "close"] {
            let auth = store(0);
            let (listener, mut config) = setup().await;
            config.history_downloader = Some(history::Downloader::new(move |_| async move {
                if mode == "key_mid_sync" {
                    return Err(history::Error::Input("synthetic history error"));
                }
                Ok(proto::HistorySync {
                    sync_type: 0,
                    ..Default::default()
                })
            }));
            let (key_sent, key_wait) = oneshot::channel::<()>();
            let (key_taken, key_seen) = oneshot::channel::<()>();
            let (synced, all_synced) = oneshot::channel::<()>();
            let fixtures: serde_json::Value =
                serde_json::from_str(include_str!("fixtures/app_state_codec.json")).unwrap();
            let good = fixtures["batches"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["variant"] == "good" && c["validate"] == true && c["minimum"].is_null())
                .unwrap();
            let text = good["input"][0].as_str().unwrap();
            let patch: Vec<u8> = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(
                    BinaryNode::new("ib")
                        .with_content(NodeContent::Children(vec![BinaryNode::new("offline")])),
                )
                .await;
                let read_iq = async |peer: &mut Peer| loop {
                    let node = peer.read().await;
                    if node.tag == "iq" {
                        return node;
                    }
                    // A "message" is the key request of a blocked
                    // collection (upstream master #3289).
                    assert!(
                        node.tag == "ack" || node.tag == "receipt" || node.tag == "message",
                        "{}",
                        node.tag
                    );
                };
                let name = |request: &BinaryNode| {
                    request
                        .child("sync")
                        .unwrap()
                        .child("collection")
                        .unwrap()
                        .attrs["name"]
                        .clone()
                };
                if mode == "close" {
                    let request = read_iq(&mut peer).await;
                    assert_eq!(name(&request), "critical_block");
                    peer.send(sync_reply(&request, None)).await;
                    let request = read_iq(&mut peer).await;
                    assert_eq!(name(&request), "critical_unblock_low");
                    // The connection ends while the second collection is asked for.
                    return;
                }
                // No key yet: "critical_block" fails twice and is blocked.
                for _ in 0..2 {
                    let request = read_iq(&mut peer).await;
                    assert_eq!(name(&request), "critical_block");
                    peer.send(sync_reply(&request, Some(patch.clone()))).await;
                }
                let held = read_iq(&mut peer).await;
                assert_eq!(name(&held), "critical_unblock_low");
                // The phone shares the key while the startup sync is still running.
                let share = proto::Message {
                    protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                        r#type: Some(
                            proto::message::protocol_message::Type::AppStateSyncKeyShare as i32,
                        ),
                        app_state_sync_key_share: Some(proto::message::AppStateSyncKeyShare {
                            keys: vec![proto::message::AppStateSyncKey {
                                key_id: Some(proto::message::AppStateSyncKeyId {
                                    key_id: Some(vec![1, 2, 3]),
                                }),
                                key_data: Some(proto::message::AppStateSyncKeyData {
                                    key_data: Some(vec![7; 32]),
                                    ..Default::default()
                                }),
                            }],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                peer.send(
                    BinaryNode::new("message")
                        .attr("id", "shared-key")
                        .attr("from", "100@s.whatsapp.net")
                        .attr("t", "1700000000")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("plaintext")
                                .with_content(NodeContent::Bytes(share.encode_to_vec())),
                        ])),
                )
                .await;
                if mode == "key_mid_sync" {
                    key_sent.send(()).unwrap();
                    key_seen.await.unwrap();
                    // As upstream 7.2.2, the key share during the sync runs the
                    // whole startup sync again, beside the first one; the key's
                    // handler only clears the blocked set, so "critical_block"
                    // is asked for once more, by the second sync.
                    peer.send(sync_reply(&held, None)).await;
                    let mut asked = std::collections::BTreeMap::<String, usize>::new();
                    while asked.values().sum::<usize>() < 8 {
                        let request = read_iq(&mut peer).await;
                        let wanted = name(&request);
                        let patch = (wanted == "critical_block").then(|| patch.clone());
                        peer.send(sync_reply(&request, patch)).await;
                        *asked.entry(wanted).or_default() += 1;
                    }
                    let counts: Vec<_> = asked.iter().map(|(n, c)| (n.as_str(), *c)).collect();
                    assert_eq!(
                        counts,
                        [
                            ("critical_block", 1),
                            ("critical_unblock_low", 1),
                            ("regular", 2),
                            ("regular_high", 2),
                            ("regular_low", 2)
                        ]
                    );
                    let extra = timeout(Duration::from_millis(500), read_iq(&mut peer)).await;
                    assert!(extra.is_err(), "unexpected {:?}", extra.map(|n| name(&n)));
                    synced.send(()).unwrap();
                    peer.closed().await;
                    return;
                }
                peer.send(sync_reply(&held, None)).await;
                for expected in ["regular_high", "regular_low", "regular"] {
                    let request = read_iq(&mut peer).await;
                    assert_eq!(name(&request), expected);
                    peer.send(sync_reply(&request, None)).await;
                }
                // Then the key is taken and the blocked collection resynced.
                let retry = read_iq(&mut peer).await;
                assert_eq!(name(&retry), "critical_block");
                peer.send(sync_reply(&retry, Some(patch.clone()))).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            pending(&mut events).await;
            let startup = {
                let socket = socket.clone();
                tokio::spawn(async move {
                    socket
                        .upsert_message(&envelope(Some(0)), messages::own::UpsertKind::Notify)
                        .await
                })
            };
            if mode == "key_mid_sync" {
                assert!(startup.await.unwrap().is_err());
                assert_eq!(socket.initial_sync_phase(), Phase::Syncing);
                key_wait.await.unwrap();
                timeout(Duration::from_secs(5), async {
                    while auth
                        .load_credentials()
                        .unwrap()
                        .my_app_state_key_id
                        .is_none()
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                // Let the key's handler finish.
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(socket.initial_sync_phase(), Phase::Syncing);
                assert!(socket.blocked_app_state_collections().await.is_empty());
                key_taken.send(()).unwrap();
                all_synced.await.unwrap();
                timeout(Duration::from_secs(2), async {
                    while socket.initial_sync_phase() != Phase::Online {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                let saved = auth
                    .get(KeyCategory::AppStateSyncVersion, &["critical_block".into()])
                    .unwrap();
                assert!(!saved.is_empty());
                assert!(socket.blocked_app_state_collections().await.is_empty());
                socket.close().await.unwrap();
            } else if mode == "key" {
                drop((key_wait, key_taken, all_synced));
                startup.await.unwrap().unwrap();
                counter_updated(&mut events, &auth).await;
                assert_eq!(socket.initial_sync_phase(), Phase::Online);
                timeout(Duration::from_secs(5), async {
                    loop {
                        let saved = auth
                            .get(KeyCategory::AppStateSyncVersion, &["critical_block".into()])
                            .unwrap();
                        if !saved.is_empty() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
                assert!(socket.blocked_app_state_collections().await.is_empty());
                socket.close().await.unwrap();
            } else {
                drop((key_wait, key_taken, all_synced));
                let _ = startup.await.unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert_ne!(socket.initial_sync_phase(), Phase::Online);
                assert_eq!(auth.load_credentials().unwrap().account_sync_counter, 0);
            }
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// Upstream master #3273: an unfinished background sync doesn't count; it runs
/// again on the next connection. Messages keep flowing meanwhile.
#[tokio::test]
async fn an_unfinished_background_sync_leaves_the_counter_and_holds_no_events() {
    timeout(Duration::from_secs(20), async {
        let auth = store(0);
        let (listener, mut config) = setup().await;
        config.history_policy = history::Policy::new(|_| false);
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/app_state_codec.json")).unwrap();
        let good = fixtures["batches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["variant"] == "good" && c["validate"] == true && c["minimum"].is_null())
            .unwrap();
        let text = good["input"][0].as_str().unwrap();
        // A patch whose key we don't have: that collection is blocked.
        let patch: Vec<u8> = (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect();
        let (asked, mut collections) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(
                BinaryNode::new("ib")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("offline")])),
            )
            .await;
            loop {
                let node = peer.read().await;
                if node.tag == "iq"
                    && node
                        .attrs
                        .get("xmlns")
                        .is_some_and(|x| x == "w:sync:app:state")
                {
                    let name = node
                        .child("sync")
                        .unwrap()
                        .child("collection")
                        .unwrap()
                        .attrs["name"]
                        .clone();
                    let blocked = (name == "critical_block").then(|| patch.clone());
                    let _ = asked.send(name);
                    peer.send(sync_reply(&node, blocked)).await;
                }
            }
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        pending(&mut events).await;
        assert_eq!(socket.initial_sync_phase(), Phase::Online);
        let mut names = std::collections::BTreeSet::new();
        while names.len() < 5 {
            names.insert(collections.recv().await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!socket.is_buffering_events());
        assert_eq!(auth.load_credentials().unwrap().account_sync_counter, 0);
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// Upstream master #3273: only our own phone sends history; someone else's
/// history notification doesn't end the wait for ours.
#[tokio::test]
async fn someone_elses_history_notification_does_not_end_the_wait() {
    timeout(Duration::from_secs(20), async {
        let auth = store(0);
        let (listener, config) = setup().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(
                BinaryNode::new("ib")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("offline")])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        pending(&mut events).await;
        assert_eq!(socket.initial_sync_phase(), Phase::AwaitingInitialSync);
        let mut foreign = envelope(Some(2));
        if let Some(key) = foreign.message.key.as_mut() {
            key.from_me = Some(false);
            key.remote_jid = Some("200@s.whatsapp.net".into());
        }
        foreign.author = "200@s.whatsapp.net".into();
        foreign.sender = "200@s.whatsapp.net".into();
        socket
            .upsert_message(&foreign, messages::own::UpsertKind::Notify)
            .await
            .unwrap();
        assert_eq!(socket.initial_sync_phase(), Phase::AwaitingInitialSync);
        assert!(socket.is_buffering_events());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3273 ("keeps messages flowing while the background sync
/// runs"): while the server hasn't answered a collection, no events are held;
/// and a synced setting, not being an initial sync's, goes out at once even
/// for a chat that never arrives.
#[tokio::test]
async fn the_background_sync_holds_no_events_while_it_waits_and_reports_settings_at_once() {
    use baileys_rs::{
        app_state::{self, KeyProvider, PatchCreate},
        auth::{KeyMutation, KeyValue},
    };
    use prost::Message as _;
    timeout(Duration::from_secs(60), async {
        let auth = store(0);
        auth.set(&[KeyMutation::put(
            "AQID",
            KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                key_data: Some(vec![7; 32]),
                ..Default::default()
            }),
        )])
        .unwrap();
        let provider = KeyProvider::from_store(auth.clone());
        let mut pin = app_state::encode_patch(
            &PatchCreate {
                name: "regular_low".into(),
                index: vec!["pin_v1".into(), "7@s.whatsapp.net".into()],
                sync_action: proto::SyncActionValue {
                    pin_action: Some(proto::sync_action_value::PinAction { pinned: Some(true) }),
                    timestamp: Some(1_700_000_000_000),
                    ..Default::default()
                },
                api_version: 5,
                operation: proto::syncd_mutation::SyncdOperation::Set as i32,
            },
            "AQID",
            &app_state::new_lthash_state(),
            &provider,
        )
        .await
        .unwrap();
        pin.patch.version = Some(proto::SyncdVersion { version: Some(1) });
        let pin = pin.patch.encode_to_vec();
        let (listener, mut config) = setup().await;
        config.history_policy = history::Policy::new(|_| false);
        let (held_tx, held) = oneshot::channel::<()>();
        let (release, released) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(
                BinaryNode::new("ib")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("offline")])),
            )
            .await;
            let (mut held_tx, mut released) = (Some(held_tx), Some(released));
            loop {
                let node = peer.read().await;
                if node.tag != "iq"
                    || node
                        .attrs
                        .get("xmlns")
                        .is_none_or(|x| x != "w:sync:app:state")
                {
                    continue;
                }
                let name = node
                    .child("sync")
                    .unwrap()
                    .child("collection")
                    .unwrap()
                    .attrs["name"]
                    .clone();
                if name == "critical_unblock_low"
                    && let (Some(tx), Some(rx)) = (held_tx.take(), released.take())
                {
                    tx.send(()).unwrap();
                    rx.await.unwrap();
                }
                let patch = (name == "regular_low").then(|| pin.clone());
                peer.send(sync_reply(&node, patch)).await;
            }
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        pending(&mut events).await;
        held.await.unwrap();
        // The deferred flush of the connection's own buffer goes first.
        timeout(Duration::from_secs(20), async {
            while socket.is_buffering_events() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // The server holds a collection: nothing is buffered meanwhile.
        for _ in 0..10 {
            assert!(!socket.is_buffering_events());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // A message meanwhile goes out at once (upstream's "keeps messages
        // flowing").
        socket
            .upsert_message(&envelope(None), messages::own::UpsertKind::Notify)
            .await
            .unwrap();
        let flowing = timeout(Duration::from_secs(20), async {
            loop {
                if let Event::MessagesUpserted(_) = events.recv().await.unwrap() {
                    return;
                }
            }
        })
        .await;
        assert!(flowing.is_ok(), "the message waited for the sync");
        release.send(()).unwrap();
        let pinned = timeout(Duration::from_secs(20), async {
            loop {
                if let Event::ChatsUpdated(chats) = events.recv().await.unwrap()
                    && chats
                        .iter()
                        .any(|c| c.id == "7@s.whatsapp.net" && c.pinned.is_some())
                {
                    return;
                }
            }
        })
        .await;
        assert!(pinned.is_ok(), "the pin of a chat that never came went out");
        counter_updated(&mut events, &auth).await;
        socket.close().await.unwrap();
        server.abort();
    })
    .await
    .unwrap();
}
