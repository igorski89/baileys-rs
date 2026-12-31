//! Upstream master #3604: a wanted history chunk is kept in the credentials
//! until the caller has it and the phone got its `hist_sync` receipt; what a
//! connection left unfinished is processed again after the next login.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    proto,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::io::Write;
use tokio::{
    net::TcpListener,
    sync::broadcast::Receiver,
    time::{Duration, timeout},
};

const ME: &str = "100@s.whatsapp.net";

async fn setup() -> (TcpListener, Config) {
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
    (listener, config)
}
fn store(adjust: impl FnOnce(&mut Credentials)) -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: ME.into(),
        ..Default::default()
    });
    adjust(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}
/// A history notification of a recent sync with one chat, inline.
fn notification() -> proto::message::HistorySyncNotification {
    let history = proto::HistorySync {
        sync_type: 3,
        conversations: vec![proto::Conversation {
            id: "200@s.whatsapp.net".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    zlib.write_all(&history.encode_to_vec()).unwrap();
    proto::message::HistorySyncNotification {
        sync_type: Some(3),
        initial_hist_bootstrap_inline_payload: Some(zlib.finish().unwrap()),
        chunk_order: Some(0),
        ..Default::default()
    }
}
fn stanza(id: &str) -> BinaryNode {
    let message = proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            r#type: Some(proto::message::protocol_message::Type::HistorySyncNotification as i32),
            history_sync_notification: Some(notification()),
            ..Default::default()
        })),
        ..Default::default()
    };
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", ME)
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(message.encode_to_vec())),
        ]))
}
fn kept(id: &str, chat: &str, starts: u32) -> PendingHistoryMessage {
    PendingHistoryMessage {
        key: Some(proto::MessageKey {
            remote_jid: Some(chat.into()),
            from_me: Some(true),
            id: Some(id.into()),
            ..Default::default()
        }),
        message_timestamp: Some(1700000000),
        notification: notification().encode_to_vec(),
        starts,
    }
}
fn is_history_receipt(node: &BinaryNode) -> bool {
    node.tag == "receipt" && node.attrs.get("type").is_some_and(|t| t == "hist_sync")
}
fn ids(list: &Option<Vec<PendingHistoryMessage>>) -> Vec<String> {
    list.iter()
        .flatten()
        .filter_map(|e| e.id().map(str::to_owned))
        .collect()
}
fn processed(creds: &Credentials) -> Vec<String> {
    creds
        .processed_history_messages
        .iter()
        .filter_map(|m| m.key.as_ref()?.id.clone())
        .collect()
}
/// Collect the history sets and upserts until `stop` says so.
/// The upserts and history sets: until `done` says there are enough (or 20 s
/// pass), then 300 ms more, for anything that must not come.
async fn watch(
    events: &mut Receiver<Event>,
    done: impl Fn(usize, usize) -> bool,
) -> (Vec<proto::WebMessageInfo>, usize) {
    let mut upserts = vec![];
    let mut sets = 0;
    for (within, stop) in [
        (Duration::from_secs(20), true),
        (Duration::from_millis(300), false),
    ] {
        let _ = timeout(within, async {
            loop {
                match events.recv().await {
                    Ok(Event::MessagesUpserted(u)) => upserts.extend(u.messages),
                    Ok(Event::MessagingHistorySet(_)) => sets += 1,
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => return,
                }
                if stop && done(upserts.len(), sets) {
                    return;
                }
            }
        })
        .await;
    }
    (upserts, sets)
}

#[tokio::test]
async fn a_chunk_is_kept_before_its_receipt_and_confirmed_after_its_event() {
    timeout(Duration::from_secs(60), async {
        let (listener, config) = setup().await;
        let store = store(|_| {});
        let (give, take) = tokio::sync::oneshot::channel::<Receiver<Event>>();
        let server_store = store.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let mut seen = take.await.unwrap();
            // As the phone sends it: a peer stanza.
            peer.send(stanza("HISTORY").attr("category", "peer")).await;
            loop {
                let node = peer.read().await;
                if node.tag == "receipt" && node.attrs.get("type").is_some_and(|t| t == "peer_msg")
                {
                    // Kept before the delivery receipt, after which the
                    // server doesn't send it again.
                    let creds = server_store.load_credentials().unwrap();
                    let entry = &creds.pending_history_messages.as_ref().unwrap()[0];
                    assert_eq!(entry.id(), Some("HISTORY"));
                    assert_eq!(entry.starts, 1);
                    assert_eq!(entry.key.as_ref().unwrap().remote_jid.as_deref(), Some(ME));
                    assert_eq!(
                        proto::message::HistorySyncNotification::decode(
                            entry.notification.as_slice()
                        )
                        .unwrap(),
                        notification()
                    );
                }
                if is_history_receipt(&node) {
                    // Only once the chunk's event went out.
                    let mut reported = false;
                    while let Ok(event) = seen.try_recv() {
                        reported |= matches!(event, Event::MessagingHistorySet(_));
                    }
                    assert!(reported);
                    assert_eq!(node.attrs["id"], "HISTORY");
                    break;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        give.send(events.resubscribe()).unwrap();
        loop {
            if let Event::MessagingHistorySet(set) = events.recv().await.unwrap() {
                assert_eq!(set.is_latest, Some(true));
                break;
            }
        }
        // Let the receipt go out before the close.
        let mut creds = store.load_credentials().unwrap();
        for _ in 0..400 {
            if !processed(&creds).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            creds = store.load_credentials().unwrap();
        }
        assert_eq!(processed(&creds), ["HISTORY"]);
        assert_eq!(creds.pending_history_messages, Some(vec![]));
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_chunk_whose_processing_failed_gets_no_receipt_and_stays_kept() {
    timeout(Duration::from_secs(60), async {
        let (listener, config) = setup().await;
        let store = store(|_| {});
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            // An inline payload that isn't zlib: processing fails.
            let mut message = stanza("BROKEN");
            let mut content = proto::Message::default();
            let mut broken = notification();
            broken.initial_hist_bootstrap_inline_payload = Some(vec![1, 2, 3]);
            content.protocol_message = Some(Box::new(proto::message::ProtocolMessage {
                r#type: Some(
                    proto::message::protocol_message::Type::HistorySyncNotification as i32,
                ),
                history_sync_notification: Some(broken),
                ..Default::default()
            }));
            message.content = Some(NodeContent::Children(vec![
                BinaryNode::new("plaintext")
                    .with_content(NodeContent::Bytes(content.encode_to_vec())),
            ]));
            peer.send(message).await;
            loop {
                let node = peer.read().await;
                assert!(!is_history_receipt(&node), "{node:?}");
                if node.tag == "iq" && node.attrs.get("xmlns").is_some_and(|x| x == "probe") {
                    peer.result(&node).await;
                    break;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        loop {
            if let Event::MessagingHistoryError(_) = events.recv().await.unwrap() {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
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
        let creds = store.load_credentials().unwrap();
        assert_eq!(ids(&creds.pending_history_messages), ["BROKEN"]);
        assert!(processed(&creds).is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn kept_chunks_go_on_after_the_next_login_without_a_second_upsert() {
    timeout(Duration::from_secs(60), async {
        let (listener, config) = setup().await;
        // A reconnect, so the chunk isn't held for the first sync.
        let store = store(|creds| {
            creds.account_sync_counter = 1;
            creds.pending_history_messages = Some(vec![
                kept("AGAIN", ME, 1),
                // Started too often, or of another account: dropped.
                kept("TIRED", ME, 3),
                kept("FOREIGN", "300@s.whatsapp.net", 1),
                // Processed already: only the receipt was missing.
                kept("DONE", ME, 1),
            ]);
            creds.processed_history_messages.push(MinimalMessage {
                key: Some(proto::MessageKey {
                    id: Some("DONE".into()),
                    ..Default::default()
                }),
                message_timestamp: Some(1700000000),
            });
        });
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            // The end of the catch-up starts the kept chunks.
            peer.send(
                BinaryNode::new("ib").with_content(NodeContent::Children(vec![
                    BinaryNode::new("offline").attr("count", "0"),
                ])),
            )
            .await;
            let mut receipts = vec![];
            while receipts.len() < 2 {
                let node = peer.read().await;
                if is_history_receipt(&node) {
                    receipts.push(node.attrs["id"].clone());
                }
            }
            receipts.sort();
            assert_eq!(receipts, ["AGAIN", "DONE"]);
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let (upserts, sets) = watch(&mut events, |_, sets| sets >= 1).await;
        // Only AGAIN is processed, and no upsert comes again.
        assert_eq!(sets, 1);
        assert!(upserts.is_empty(), "{upserts:?}");
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.pending_history_messages, Some(vec![]));
        assert_eq!(processed(&creds), ["DONE", "AGAIN"]);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_logout_drops_the_kept_chunks() {
    timeout(Duration::from_secs(60), async {
        let (listener, config) = setup().await;
        // A reconnect: the catch-up doesn't end, so nothing resumes.
        let store = store(|creds| {
            creds.account_sync_counter = 1;
            creds.pending_history_messages = Some(vec![kept("AGAIN", ME, 1)]);
        });
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            loop {
                let node = peer.read().await;
                assert!(!is_history_receipt(&node), "{node:?}");
                if node.child("remove-companion-device").is_some() {
                    peer.result(&node).await;
                    break;
                }
            }
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(20)).await.unwrap();
        socket.logout().await.unwrap();
        server.await.unwrap();
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.pending_history_messages, Some(vec![]));
    })
    .await
    .unwrap();
}

#[test]
fn kept_chunks_round_trip_in_the_credentials() {
    let mut creds = Credentials::generate().unwrap();
    let json = serde_json::to_value(&creds).unwrap();
    assert!(json.get("pendingHistoryMessages").is_none());
    creds.pending_history_messages = Some(vec![kept("A", ME, 2)]);
    let json = serde_json::to_value(&creds).unwrap();
    let entry = &json["pendingHistoryMessages"][0];
    assert_eq!(entry["notification"]["type"], "Buffer");
    assert_eq!(entry["starts"], 2);
    assert_eq!(entry["key"]["id"], "A");
    let back: Credentials = serde_json::from_value(json).unwrap();
    assert_eq!(
        back.pending_history_messages,
        creds.pending_history_messages
    );
}

#[tokio::test]
async fn a_chunk_finished_before_the_login_stays_kept_for_its_receipt() {
    timeout(Duration::from_secs(60), async {
        let (listener, config) = setup().await;
        let store = store(|_| {});
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            // Before the login: processed, but nobody to confirm it to.
            peer.send(stanza("EARLY")).await;
            loop {
                let node = peer.read().await;
                assert!(!is_history_receipt(&node), "{node:?}");
                if node.tag == "iq" && node.attrs.get("xmlns").is_some_and(|x| x == "probe") {
                    peer.result(&node).await;
                    break;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let (_, sets) = watch(&mut events, |_, sets| sets >= 1).await;
        assert_eq!(sets, 1);
        let creds = store.load_credentials().unwrap();
        assert_eq!(processed(&creds), ["EARLY"]);
        assert_eq!(ids(&creds.pending_history_messages), ["EARLY"]);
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

#[tokio::test]
async fn a_chunk_received_again_is_confirmed_again_but_not_processed() {
    timeout(Duration::from_secs(60), async {
        let (listener, config) = setup().await;
        let store = store(|_| {});
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.send(stanza("TWICE").attr("category", "peer")).await;
            let mut receipts = 0;
            while receipts < 1 {
                if is_history_receipt(&peer.read().await) {
                    receipts += 1;
                }
            }
            // The phone missed the receipt and sends it again.
            peer.send(stanza("TWICE").attr("category", "peer")).await;
            while receipts < 2 {
                if is_history_receipt(&peer.read().await) {
                    receipts += 1;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let (_, sets) = watch(&mut events, |_, sets| sets >= 1).await;
        assert_eq!(sets, 1);
        assert_eq!(processed(&store.load_credentials().unwrap()), ["TWICE"]);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream's "asks the app about a chunk once" and "is confirmed at once and
/// not kept when the app does not want it".
#[tokio::test]
async fn an_unwanted_chunk_is_asked_about_once_confirmed_at_once_and_not_kept() {
    timeout(Duration::from_secs(60), async {
        let (listener, mut config) = setup().await;
        let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        config.history_policy = baileys_rs::history::Policy::new({
            let asked = asked.clone();
            // Upstream also asks about each sync type at startup; only the
            // chunk's own question is counted.
            move |n| {
                if n.initial_hist_bootstrap_inline_payload.is_some() {
                    asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                false
            }
        });
        let store = store(|_| {});
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.send(stanza("UNWANTED")).await;
            loop {
                if is_history_receipt(&peer.read().await) {
                    break;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let (upserts, sets) = watch(&mut events, |upserts, _| upserts >= 1).await;
        assert_eq!(upserts.len(), 1);
        assert_eq!(sets, 0);
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(ids(&store.load_credentials().unwrap().pending_history_messages).is_empty());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
