#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    app_state::CollectionRequest,
    auth::{Contact, KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore},
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    socket::{Config, Event, Socket},
};
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
async fn setup() -> (TcpListener, Config, SqliteAuthStore) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        initialize_session: false,
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        query_timeout: Duration::from_secs(3),
        ..Default::default()
    };
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100@s.whatsapp.net".into(),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    (listener, config, store)
}
fn reply(request: &BinaryNode, name: &str, patch: Option<Vec<u8>>) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                BinaryNode::new("collection")
                    .attr("name", name)
                    .attr("has_more_patches", "false")
                    .with_content(NodeContent::Children(
                        patch
                            .map(|p| {
                                vec![BinaryNode::new("patch").with_content(NodeContent::Bytes(p))]
                            })
                            .unwrap_or_default(),
                    )),
            ])),
        ]))
}
fn notify(id: &str, children: Vec<BinaryNode>) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("id", id)
        .attr("from", "s.whatsapp.net")
        .attr("type", "server_sync")
        .with_content(NodeContent::Children(children))
}
fn collection() -> BinaryNode {
    BinaryNode::new("collection")
        .attr("name", "regular")
        .attr("version", "999")
}
#[tokio::test]
async fn manual_dispatch_and_ack_trace_match_original_handler() {
    timeout(Duration::from_secs(20), async {
        let cases: Value =
            serde_json::from_str(include_str!("fixtures/app_state_notifications.json")).unwrap();
        for case in cases
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["ackFail"] == false)
        {
            let node: BinaryNode = serde_json::from_value(case["node"].clone()).unwrap();
            let expected = case["expected"]["trace"].as_array().unwrap().clone();
            let fail = case["fail"].as_bool().unwrap();
            let (listener, mut config, store) = setup().await;
            config.process_app_state_notifications = false;
            let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let logs = observed.clone();
            let (finished, done) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                // Upstream 7.2.1 acks at once and resyncs on detached tasks,
                // so the ack and the sync queries arrive in either order.
                for _ in 0..expected.len() {
                    let request = peer.read().await;
                    if request.tag == "iq" {
                        let sync = request.child("sync").unwrap();
                        let names: Vec<String> = sync
                            .children("collection")
                            .map(|c| c.attrs["name"].clone())
                            .collect();
                        let mut comparable = request.clone();
                        comparable.attrs.shift_remove("id");
                        assert_eq!(
                            comparable,
                            baileys_rs::app_state::collection_query(
                                &names
                                    .iter()
                                    .map(|name| CollectionRequest {
                                        name: name.clone(),
                                        version: 0,
                                        force_snapshot: false
                                    })
                                    .collect::<Vec<_>>()
                            )
                        );
                        logs.lock()
                            .unwrap()
                            .push(json!({"operation":"sync","names":names,"initial":false}));
                        if fail {
                            peer.send(
                                BinaryNode::new("iq")
                                    .attr("id", &request.attrs["id"])
                                    .attr("type", "error")
                                    .with_content(NodeContent::Children(vec![
                                        BinaryNode::new("error")
                                            .attr("code", "503")
                                            .attr("text", "synthetic sync error"),
                                    ])),
                            )
                            .await;
                        } else {
                            peer.send(reply(&request, &names[0], None)).await;
                        }
                    } else {
                        logs.lock()
                            .unwrap()
                            .push(json!({"operation":"ack","node":request}));
                    }
                }
                finished.send(()).unwrap();
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            let result = socket.handle_app_state_notification(&node).await;
            assert_eq!(
                result.is_err(),
                case["expected"]["error"].is_string(),
                "{}",
                case
            );
            if let Ok(handled) = result {
                assert!(handled);
            }
            done.await.unwrap();
            // No message upsert is generated by server_sync notifications.
            assert!(
                !std::iter::from_fn(|| events.try_recv().ok())
                    .any(|e| matches!(e, Event::MessagesUpserted(_)))
            );
            socket.close().await.unwrap();
            server.await.unwrap();
            let sorted = |v: &Value| {
                let mut ops: Vec<String> =
                    v.as_array().unwrap().iter().map(Value::to_string).collect();
                ops.sort();
                ops
            };
            assert_eq!(
                sorted(&json!(*observed.lock().unwrap())),
                sorted(&case["expected"]["trace"]),
                "{}",
                case
            );
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn automatic_notifications_ack_at_once_resync_every_collection_and_keep_queries_live() {
    timeout(Duration::from_secs(10), async {
        let (listener, config, store) = setup().await;
        store
            .set(&[KeyMutation::put(
                "AQID",
                KeyValue::AppStateSyncKey(proto::message::AppStateSyncKeyData {
                    key_data: Some(vec![7; 32]),
                    ..Default::default()
                }),
            )])
            .unwrap();
        let fixtures: Value =
            serde_json::from_str(include_str!("fixtures/app_state_codec.json")).unwrap();
        let patches: Vec<_> = fixtures["batches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["variant"] == "good" && c["validate"] == true && c["minimum"].is_null())
            .unwrap()["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| unhex(p.as_str().unwrap()))
            .collect();
        let (waiting, ready) = tokio::sync::oneshot::channel();
        let (finished, done) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(notify(
                "N1",
                vec![
                    collection(),
                    BinaryNode::new("collection").attr("name", "ignored"),
                    collection(),
                ],
            ))
            .await;
            peer.send(notify("N2", vec![collection()])).await;
            // Both notifications are acked while the first resyncs are still
            // unanswered (upstream 7.2.1); 7.0.2 held each ack for its resync.
            // Different collections sync in parallel (7.2.2's keyed lock).
            let mut held = std::collections::VecDeque::new();
            let mut acks = vec![];
            while held.is_empty() || acks.len() < 2 {
                let node = peer.read().await;
                match node.tag.as_str() {
                    "ack" => acks.push(node.attrs["id"].clone()),
                    "iq" => held.push_back(node),
                    other => panic!("unexpected {other} while the first resync is held"),
                }
            }
            assert_eq!(acks, ["N1", "N2"]);
            waiting.send(()).unwrap();
            loop {
                let node = peer.read().await;
                if node.attrs.get("xmlns").is_some_and(|x| x == "probe") {
                    peer.result(&node).await;
                    break;
                }
                held.push_back(node);
            }
            // "regular" twice (once per notification, listed twice in N1 but
            // synced once for it), one after the other, and "ignored" once.
            let mut synced = vec![];
            while synced.len() < 3 {
                let request = match held.pop_front() {
                    Some(request) => request,
                    None => peer.read().await,
                };
                let wanted = request.child("sync").unwrap();
                assert_eq!(wanted.children("collection").count(), 1);
                let wanted = wanted.child("collection").unwrap();
                let name = wanted.attrs["name"].clone();
                let version = wanted.attrs["version"].clone();
                let patch = match (name.as_str(), version.as_str()) {
                    ("regular", "0") => Some(patches[0].clone()),
                    ("regular", "1") => Some(patches[1].clone()),
                    ("ignored", "0") => None,
                    other => panic!("unexpected sync {other:?}"),
                };
                peer.send(reply(&request, &name, patch)).await;
                synced.push(format!("{name}@{version}"));
            }
            synced.sort();
            assert_eq!(synced, ["ignored@0", "regular@0", "regular@1"]);
            // N1 lists "regular" twice but resyncs it once: nothing else follows.
            assert!(
                timeout(Duration::from_millis(300), peer.read())
                    .await
                    .is_err()
            );
            // A failed resync is logged; the ack carries no error.
            peer.send(notify("N3", vec![collection()])).await;
            let pending = [peer.read().await, peer.read().await];
            let ack = pending.iter().find(|n| n.tag == "ack").unwrap();
            assert_eq!(ack.attrs["id"], "N3");
            assert!(!ack.attrs.contains_key("error"));
            let failed = pending.iter().find(|n| n.tag == "iq").unwrap().clone();
            // Upstream 7.2.2 retries a failed page once, from a snapshot, then
            // gives the collection up.
            let mut request = failed;
            for snapshot in ["false", "true"] {
                let wanted = request.child("sync").unwrap().child("collection").unwrap();
                assert_eq!(wanted.attrs["version"], "2");
                assert_eq!(wanted.attrs["return_snapshot"], snapshot);
                peer.send(
                    BinaryNode::new("iq")
                        .attr("id", &request.attrs["id"])
                        .attr("type", "error")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("error").attr("code", "503"),
                        ])),
                )
                .await;
                if snapshot == "false" {
                    request = peer.read().await;
                }
            }
            peer.send(notify("N4", vec![])).await;
            assert_eq!(peer.read().await.attrs["id"], "N4");
            finished.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        ready.await.unwrap();
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .attr("xmlns", "probe"),
                None,
            )
            .await
            .unwrap();
        done.await.unwrap();
        socket.flush_events().unwrap();
        let mut chats = Vec::new();
        while let Ok(event) = events.try_recv() {
            if let Event::ChatsUpdated(updates) = event {
                chats.extend(updates)
            }
        }
        assert_eq!(
            chats.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            ["0", "1"]
        );
        assert!(chats.iter().all(|c| c.mute_end_time == Some(Some(0.0))));
        let states = store
            .get(KeyCategory::AppStateSyncVersion, &["regular".into()])
            .unwrap();
        assert!(
            matches!(states.get("regular"),Some(KeyValue::AppStateSyncVersion(s))if s.version==2)
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn disabled_automatic_dispatch_and_closed_ack_failure_preserve_manual_results() {
    timeout(Duration::from_secs(8), async {
        let (listener, mut config, store) = setup().await;
        config.process_app_state_notifications = false;
        let node = notify("MANUAL", vec![]);
        let sent = node.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(sent).await;
            let probe = peer.read().await;
            assert_eq!(probe.tag, "iq");
            peer.result(&probe).await;
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "MANUAL");
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        loop {
            if let Event::Node(n) = events.recv().await.unwrap()
                && n.attrs.get("id").is_some_and(|id| id == "MANUAL")
            {
                break;
            }
        }
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .attr("xmlns", "probe"),
                None,
            )
            .await
            .unwrap();
        assert!(socket.handle_app_state_notification(&node).await.unwrap());
        socket.close().await.unwrap();
        server.await.unwrap();
        assert!(socket.handle_app_state_notification(&node).await.unwrap());
        assert!(
            !socket
                .handle_app_state_notification(
                    &BinaryNode::new("notification").attr("type", "picture")
                )
                .await
                .unwrap()
        );
        // Upstream 7.2.1: the resync runs detached and its failure is only
        // logged; a collection without a name is skipped.
        assert!(
            socket
                .handle_app_state_notification(&notify("FAIL", vec![collection()]))
                .await
                .unwrap()
        );
        assert!(
            socket
                .handle_app_state_notification(&notify(
                    "MISSING",
                    vec![BinaryNode::new("collection")]
                ))
                .await
                .unwrap()
        );
    })
    .await
    .unwrap();
}
