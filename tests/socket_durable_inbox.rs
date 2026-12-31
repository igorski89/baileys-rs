//! The durable inbox (DURABLE_INBOX.md): a received message is kept until its
//! event's receipt is let go, and delivered again after a restart.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    messages, proto,
    signal::direct,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use support::hex;
use tokio::{
    net::TcpListener,
    sync::broadcast::Receiver,
    time::{Duration, timeout},
};

fn paired(store: &SqliteAuthStore) {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    let mut creds: Credentials = serde_json::from_value(fixture["empty"].clone()).unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
    let node =
        baileys_rs::binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
}
fn open(temp: &tempfile::TempDir) -> SqliteAuthStore {
    SqliteAuthStore::open(temp.path()).unwrap()
}
async fn listener() -> (TcpListener, Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        initialize_session: false,
        query_timeout: Duration::from_secs(2),
        ..Default::default()
    };
    (listener, config)
}
fn plaintext(id: &str, text: &str) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", "200@s.whatsapp.net")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(
                proto::Message {
                    conversation: Some(text.into()),
                    ..Default::default()
                }
                .encode_to_vec(),
            )),
        ]))
}
/// Connect, let the server send `nodes`, and return the socket and events.
async fn connect(
    store: SqliteAuthStore,
    nodes: Vec<BinaryNode>,
) -> (Socket, Receiver<Event>, tokio::task::JoinHandle<()>) {
    connect_with(store, nodes, |_| {}).await
}
async fn connect_with(
    store: SqliteAuthStore,
    nodes: Vec<BinaryNode>,
    adjust: impl FnOnce(&mut Config),
) -> (Socket, Receiver<Event>, tokio::task::JoinHandle<()>) {
    let (listener, mut config) = listener().await;
    adjust(&mut config);
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success")).await;
        for node in nodes {
            peer.send(node).await;
        }
        peer.closed().await;
    });
    let (socket, events) = Socket::connect(config, store).await.unwrap();
    socket.wait_for_open(SHOULD).await.unwrap();
    (socket, events, server)
}
/// How long a test waits for something that should happen: it returns as soon
/// as it does, so only a failure waits this long.
const SHOULD: Duration = Duration::from_secs(20);
/// How long a test watches for something that must not happen.
const SETTLE: Duration = Duration::from_millis(300);
/// Feed events to `handle` until it says it has what it waited for (or
/// `SHOULD` passes), then for `SETTLE` more, for anything that must not come.
async fn drive(events: &mut Receiver<Event>, mut handle: impl FnMut(Event) -> bool) {
    let _ = timeout(SHOULD, async {
        loop {
            match events.recv().await {
                Ok(event) => {
                    if handle(event) {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(_) => return,
            }
        }
    })
    .await;
    let _ = timeout(SETTLE, async {
        loop {
            match events.recv().await {
                Ok(event) => {
                    handle(event);
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(_) => return,
            }
        }
    })
    .await;
}
/// The next upsert, live or replayed, and whether it was replayed.
async fn next(
    events: &mut Receiver<Event>,
    within: Duration,
) -> Option<(String, bool, messages::own::Upsert)> {
    timeout(within, async {
        loop {
            match events.recv().await.unwrap() {
                Event::MessagesUpserted(u) => return (id(&u), false, u),
                Event::MessagesReplayed(u) => return (id(&u), true, u),
                _ => {}
            }
        }
    })
    .await
    .ok()
}
/// The next upsert, let go at once: its kept rows are confirmed.
async fn next_upsert(events: &mut Receiver<Event>, within: Duration) -> Option<(String, bool)> {
    next(events, within)
        .await
        .map(|(id, replayed, _)| (id, replayed))
}
/// The next upsert, from a caller that couldn't store it: held and dropped
/// unconfirmed, so its kept rows stay.
async fn next_unstored(events: &mut Receiver<Event>, within: Duration) -> Option<(String, bool)> {
    next(events, within).await.map(|(id, replayed, upsert)| {
        drop(upsert.receipt.hold());
        (id, replayed)
    })
}
/// The kept rows, once they settle at `expected` (deletion is asynchronous).
async fn kept(socket: &Socket, expected: usize) -> usize {
    let mut count = socket.kept_messages().await.unwrap();
    for _ in 0..400 {
        if count == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        count = socket.kept_messages().await.unwrap();
    }
    count
}
fn id(upsert: &messages::own::Upsert) -> String {
    upsert.messages[0]
        .key
        .as_ref()
        .and_then(|k| k.id.clone())
        .unwrap_or_default()
}
async fn finish(socket: Socket, server: tokio::task::JoinHandle<()>) {
    socket.close().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn an_unstored_message_comes_back_after_a_restart_until_let_go() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        // Received and delivered, but the caller couldn't store it.
        let (socket, mut events, server) =
            connect(store.clone(), vec![plaintext("KEEP", "kept")]).await;
        assert_eq!(
            next_unstored(&mut events, SHOULD).await,
            Some(("KEEP".into(), false))
        );
        assert_eq!(kept(&socket, 1).await, 1);
        finish(socket, server).await;

        // Reconnects in the same process don't deliver it again, and don't
        // count as failed attempts.
        for _ in 0..4 {
            let (socket, mut events, server) = connect(store.clone(), vec![]).await;
            assert_eq!(
                next_upsert(&mut events, Duration::from_millis(300)).await,
                None
            );
            finish(socket, server).await;
        }

        // After a restart (a new store handle) it is replayed, and let go.
        let (socket, mut events, server) = connect(open(&temp), vec![]).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("KEEP".into(), true))
        );
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;

        // Let go: it never comes back.
        let (socket, mut events, server) = connect(open(&temp), vec![]).await;
        assert_eq!(
            next_upsert(&mut events, Duration::from_millis(300)).await,
            None
        );
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_held_message_stays_kept_until_confirmed() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, mut events, server) = connect(store, vec![plaintext("HELD", "held")]).await;
        let (_, _, upsert) = next(&mut events, SHOULD).await.unwrap();
        assert_eq!(upsert.receipt.len(), 1);
        let held = upsert.receipt.hold();
        drop(upsert);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(socket.kept_messages().await.unwrap(), 1);
        // Confirmed from another task, as a caller storing it elsewhere would.
        tokio::spawn(async move { held.confirm() }).await.unwrap();
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_receiver_that_has_not_read_the_event_delays_the_confirmation() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (listener, config) = listener().await;
        let (go, send) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            send.await.unwrap();
            peer.send(plaintext("TWO", "two receivers")).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(SHOULD).await.unwrap();
        let mut second = socket.subscribe();
        go.send(()).unwrap();
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("TWO".into(), false))
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(socket.kept_messages().await.unwrap(), 1);
        assert_eq!(
            next_upsert(&mut second, SHOULD).await,
            Some(("TWO".into(), false))
        );
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

fn sender_for(creds: &Credentials) -> direct::Repository {
    let sender_auth = SqliteAuthStore::in_memory().unwrap();
    sender_auth
        .save_credentials(&Credentials::generate().unwrap())
        .unwrap();
    let sender = direct::Repository::new(sender_auth);
    sender
        .inject_session(
            creds.me_id().unwrap(),
            &direct::Bundle {
                registration_id: creds.registration_id.into(),
                identity: baileys_rs::crypto::signal_public_key(&creds.signed_identity_key.public)
                    .unwrap()
                    .to_vec(),
                signed: direct::PublicPreKey {
                    id: creds.signed_pre_key.key_id,
                    public: baileys_rs::crypto::signal_public_key(
                        &creds.signed_pre_key.key_pair.public,
                    )
                    .unwrap()
                    .to_vec(),
                },
                signature: creds.signed_pre_key.signature.clone(),
                pre_key: None,
            },
        )
        .unwrap();
    sender
}
fn encrypted(id: &str, ciphertext: Vec<u8>) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", "200@s.whatsapp.net")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("enc")
                .attr("type", "pkmsg")
                .with_content(NodeContent::Bytes(ciphertext)),
        ]))
}

#[tokio::test]
async fn a_redelivered_stanza_is_dropped_and_the_kept_row_stays() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let creds = store.load_credentials().unwrap();
        let ciphertext = sender_for(&creds)
            .encrypt(
                creds.me_id().unwrap(),
                &messages::encode(&proto::Message {
                    conversation: Some("once".into()),
                    ..Default::default()
                })
                .unwrap(),
            )
            .unwrap()
            .ciphertext;
        let node = encrypted("TWICE", ciphertext);
        let (listener, config) = listener().await;
        let (done, ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.send(node.clone()).await;
            // WhatsApp sends it again, as after a crash before the receipt.
            peer.send(node).await;
            loop {
                let sent = peer.read().await;
                if sent.tag == "ack" && sent.attrs.get("error").map(String::as_str) == Some("487") {
                    break;
                }
            }
            done.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(SHOULD).await.unwrap();
        assert_eq!(
            next_unstored(&mut events, SHOULD).await,
            Some(("TWICE".into(), false))
        );
        ready.await.unwrap();
        assert_eq!(kept(&socket, 1).await, 1);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_stanza_with_a_part_that_failed_is_not_kept() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let mut node = plaintext("PARTIAL", "half");
        if let Some(NodeContent::Children(children)) = &mut node.content {
            children.push(
                BinaryNode::new("enc")
                    .attr("type", "msg")
                    .with_content(NodeContent::Bytes(vec![1, 2, 3])),
            );
        }
        let (socket, mut events, server) = connect(store, vec![node]).await;
        // Held, so an empty inbox can't be a confirmation.
        let (_, _, upsert) = next(&mut events, SHOULD).await.unwrap();
        assert!(upsert.receipt.is_empty());
        let _held = upsert.receipt.hold();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(socket.kept_messages().await.unwrap(), 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_encrypted_store_seals_kept_messages() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("auth.sqlite3");
        let secret = "a message only the inbox holds";
        for key in [None, Some([7u8; 32])] {
            let _ = std::fs::remove_file(&path);
            let store = match &key {
                Some(key) => SqliteAuthStore::open_file_with_key(&path, key).unwrap(),
                None => SqliteAuthStore::open_file(&path).unwrap(),
            };
            paired(&store);
            let (socket, mut events, server) =
                connect(store, vec![plaintext("SEALED", secret)]).await;
            assert!(
                next_unstored(&mut events, SHOULD)
                    .await
                    .is_some()
            );
            assert_eq!(kept(&socket, 1).await, 1);
            finish(socket, server).await;
            let mut bytes = Vec::new();
            for entry in std::fs::read_dir(temp.path()).unwrap() {
                bytes.extend(std::fs::read(entry.unwrap().path()).unwrap());
            }
            let contains = |needle: &[u8]| bytes.windows(needle.len()).any(|w| w == needle);
            // The text is never on disk as is: the row holds protobuf.
            assert!(!contains(secret.as_bytes()));
            // The row's key is readable without a key, and hashed with one.
            assert_eq!(
                contains(b"200@s.whatsapp.net||SEALED|false"),
                key.is_none(),
                "readable key id with key {key:?}"
            );
            // So is the row's data.
            assert_eq!(
                contains(b"\"sender\":\"200@s.whatsapp.net\""),
                key.is_none(),
                "readable row data with key {key:?}"
            );
            for entry in std::fs::read_dir(temp.path()).unwrap() {
                std::fs::remove_file(entry.unwrap().path()).unwrap();
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn encrypting_a_store_in_place_seals_its_kept_messages() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("auth.sqlite3");
        let store = SqliteAuthStore::open_file(&path).unwrap();
        paired(&store);
        let (socket, mut events, server) =
            connect(store, vec![plaintext("MOVED", "before the key")]).await;
        assert!(
            next_unstored(&mut events, SHOULD)
                .await
                .is_some()
        );
        finish(socket, server).await;
        // Opened with a key, the store is encrypted in place, rows included.
        let store = SqliteAuthStore::open_file_with_key(&path, &[9; 32]).unwrap();
        let (socket, mut events, server) = connect(store, vec![]).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("MOVED".into(), true))
        );
        finish(socket, server).await;
        let mut bytes = Vec::new();
        for entry in std::fs::read_dir(temp.path()).unwrap() {
            bytes.extend(std::fs::read(entry.unwrap().path()).unwrap());
        }
        let needle = b"200@s.whatsapp.net||MOVED|false";
        assert!(!bytes.windows(needle.len()).any(|w| w == needle));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unstored_message_survives_more_restarts_than_the_attempts_cap() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, mut events, server) =
            connect(store, vec![plaintext("OUTAGE", "queue down")]).await;
        assert!(
            next_unstored(&mut events, SHOULD)
                .await
                .is_some()
        );
        finish(socket, server).await;
        // The caller can't store it (say its queue is down) through five restarts.
        for _ in 0..5 {
            let (socket, mut events, server) = connect(open(&temp), vec![]).await;
            assert_eq!(
                next_unstored(&mut events, SHOULD).await,
                Some(("OUTAGE".into(), true))
            );
            finish(socket, server).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn kept_messages_past_the_maximum_age_are_dropped() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, mut events, server) = connect(store, vec![plaintext("OLD", "too old")]).await;
        assert!(
            next_unstored(&mut events, SHOULD)
                .await
                .is_some()
        );
        finish(socket, server).await;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let (socket, mut events, server) = connect_with(open(&temp), vec![], |config| {
            config.durable_inbox_max_age = Duration::ZERO;
        })
        .await;
        assert_eq!(
            next_upsert(&mut events, Duration::from_millis(500)).await,
            None
        );
        assert_eq!(socket.kept_messages().await.unwrap(), 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn manual_decryption_keeps_nothing() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, _events, server) = connect_with(store, vec![], |config| {
            config.process_messages = false;
        })
        .await;
        let decrypted = socket
            .decrypt_message(plaintext("MANUAL", "by hand"))
            .await
            .unwrap();
        assert_eq!(decrypted.inbox_seq, None);
        assert_eq!(socket.kept_messages().await.unwrap(), 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_receipt_rejoins_a_message_whose_key_cleanup_rewrote() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        // A hosted device's JID: cleanup rewrites it before the upsert, which
        // leaves the event buffer with the receipt.
        let mut node = plaintext("HOSTED", "from a hosted device");
        node.attrs.insert("from".into(), "200:99@hosted".into());
        let (socket, mut events, server) = connect(store, vec![node]).await;
        let (_, _, upsert) = next(&mut events, SHOULD).await.unwrap();
        let key = upsert.messages[0].key.clone().unwrap();
        assert_ne!(key.remote_jid.as_deref(), Some("200:99@hosted"), "{key:?}");
        assert_eq!(upsert.receipt.len(), 1);
        let held = upsert.receipt.hold();
        drop(upsert);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(socket.kept_messages().await.unwrap(), 1);
        held.confirm();
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn peer_stanzas_from_our_own_phone_are_not_kept() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let me = store.load_credentials().unwrap().me.clone().unwrap().id;
        let own = baileys_rs::jid::normalized_user(&me);
        let mut node = plaintext("PEER", "from our phone");
        node.attrs.insert("from".into(), own);
        node.attrs.insert("category".into(), "peer".into());
        let (socket, mut events, server) = connect(store, vec![node]).await;
        // Held, so an empty inbox can't be a confirmation.
        let (_, _, upsert) = next(&mut events, SHOULD).await.unwrap();
        assert!(upsert.receipt.is_empty());
        let _held = upsert.receipt.hold();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(socket.kept_messages().await.unwrap(), 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_replayed_message_brings_its_raw_bytes() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let node = plaintext("RAW", "raw bytes too");
        let expected = match &node.content {
            Some(NodeContent::Children(children)) => match &children[0].content {
                Some(NodeContent::Bytes(bytes)) => bytes.clone(),
                _ => unreachable!(),
            },
            _ => unreachable!(),
        };
        let raw = |config: &mut Config| config.emit_raw_messages = true;
        let (socket, mut events, server) = connect_with(store, vec![node], raw).await;
        assert!(
            next_unstored(&mut events, SHOULD)
                .await
                .is_some()
        );
        finish(socket, server).await;
        let (socket, mut events, server) = connect_with(open(&temp), vec![], raw).await;
        let bytes = timeout(SHOULD, async {
            loop {
                if let Event::RawMessage(raw) = events.recv().await.unwrap() {
                    return raw.bytes.to_vec();
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(bytes, expected);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn messages_a_lagging_receiver_never_took_stay_kept() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let nodes = (0..4)
            .map(|i| plaintext(&format!("LAG{i}"), "overflow"))
            .collect();
        let (socket, mut events, server) = connect_with(store, nodes, |config| {
            config.event_capacity = 1;
        })
        .await;
        assert_eq!(kept(&socket, 4).await, 4);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut received = 0;
        loop {
            match events.try_recv() {
                Ok(Event::MessagesUpserted(_)) => received += 1,
                Ok(_) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(_) => break,
            }
        }
        assert!(received < 4, "nothing lagged");
        assert_eq!(kept(&socket, 4 - received).await, 4 - received);
        finish(socket, server).await;
        // After a restart the ones it never took come back.
        let (socket, mut events, server) = connect(open(&temp), vec![]).await;
        for _ in 0..4 - received {
            let (_, replayed) = next_upsert(&mut events, SHOULD)
                .await
                .unwrap();
            assert!(replayed);
        }
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_message_with_no_receiver_stays_kept() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, events, server) = connect(store, vec![plaintext("NOBODY", "unheard")]).await;
        drop(events);
        assert_eq!(kept(&socket, 1).await, 1);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(socket.kept_messages().await.unwrap(), 1);
        finish(socket, server).await;
        let (socket, mut events, server) = connect(open(&temp), vec![]).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("NOBODY".into(), true))
        );
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn group_and_offline_messages_keep_their_receipts_through_the_buffer() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let mut group = plaintext("GROUP", "in a group");
        group.attrs.insert("from".into(), "123-456@g.us".into());
        group
            .attrs
            .insert("participant".into(), "200@s.whatsapp.net".into());
        let mut offline = plaintext("OFFLINE", "while away");
        offline.attrs.insert("offline".into(), "1".into());
        let (socket, mut events, server) = connect(store, vec![group, offline]).await;
        let mut seen = std::collections::BTreeMap::new();
        while seen.len() < 2 {
            let (id, _, upsert) = next(&mut events, SHOULD).await.unwrap();
            if id == "GROUP" {
                assert!(
                    upsert.messages[0]
                        .key
                        .as_ref()
                        .unwrap()
                        .participant
                        .is_some()
                );
            }
            seen.insert(id, (upsert.kind, upsert.receipt.len()));
        }
        assert_eq!(seen["GROUP"].1, 1);
        assert_eq!(seen["OFFLINE"], (messages::own::UpsertKind::Append, 1));
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_socket_made_with_new_replays_kept_messages_once_it_opens() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, mut events, server) =
            connect(store.clone(), vec![plaintext("KEEP", "kept")]).await;
        assert_eq!(
            next_unstored(&mut events, SHOULD).await,
            Some(("KEEP".into(), false))
        );
        finish(socket, server).await;

        // After a restart, a socket made with `Socket::new` replays it once
        // its connection opens, and not again on its next connection.
        let (listener, mut config) = listener().await;
        config.reconnect = baileys_rs::reconnect::Reconnect::Off;
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                peer.closed().await;
            }
        });
        let (socket, mut events) = Socket::new(config, open(&temp)).unwrap();
        socket.open().await.unwrap();
        assert_eq!(
            next_unstored(&mut events, SHOULD).await,
            Some(("KEEP".into(), true))
        );
        socket.disconnect().await.unwrap();
        socket.open().await.unwrap();
        assert_eq!(
            next_upsert(&mut events, Duration::from_millis(300)).await,
            None
        );
        socket.destroy().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// The receipt the client sends for message `id`.
async fn receipt_for(peer: &mut Peer, id: &str) -> BinaryNode {
    timeout(SHOULD, async {
        loop {
            let node = peer.read().await;
            if node.tag == "receipt" && node.attrs.get("id").is_some_and(|i| i == id) {
                return node;
            }
        }
    })
    .await
    .expect("a receipt")
}

#[tokio::test]
async fn messages_arrive_through_every_connection_of_a_socket_made_with_new() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (listener, mut config) = listener().await;
        config.reconnect = baileys_rs::reconnect::Reconnect::policy(|_| Some(Duration::ZERO));
        let (peers, mut accepted) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let _ = peers.send(Peer::accept(stream).await);
            }
        });
        let (socket, mut events) = Socket::new(config, store).unwrap();
        let mut ids = vec![];
        for round in 0..3 {
            let opening = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = accepted.recv().await.unwrap();
            peer.send(BinaryNode::new("success")).await;
            opening.await.unwrap().unwrap();
            // An online message, then one from the offline queue.
            let online = format!("ONLINE{round}");
            peer.send(plaintext(&online, "live")).await;
            assert_eq!(
                next_upsert(&mut events, SHOULD).await,
                Some((online.clone(), false))
            );
            let receipt = receipt_for(&mut peer, &online).await;
            // Each connection starts with inactive receipts, as upstream's.
            assert_eq!(
                receipt.attrs.get("type").map(String::as_str),
                Some("inactive"),
                "{receipt:?}"
            );
            let offline = format!("OFFLINE{round}");
            peer.send(plaintext(&offline, "queued").attr("offline", "1"))
                .await;
            assert_eq!(
                next_upsert(&mut events, SHOULD).await,
                Some((offline.clone(), false))
            );
            receipt_for(&mut peer, &offline).await;
            ids.push(online);
            match round {
                // disconnect() and open() again
                0 => socket.disconnect().await.unwrap(),
                // the server drops it and the socket reconnects by itself
                1 => {
                    drop(peer);
                    let mut status = socket.watch_status();
                    status
                        .wait_for(|s| *s == baileys_rs::socket::SocketStatus::Open)
                        .await
                        .unwrap();
                    let mut peer = accepted.recv().await.unwrap();
                    let again = "AGAIN".to_string();
                    peer.send(plaintext(&again, "after a drop")).await;
                    assert_eq!(
                        next_upsert(&mut events, SHOULD).await,
                        Some((again.clone(), false))
                    );
                    receipt_for(&mut peer, &again).await;
                    socket.disconnect().await.unwrap();
                }
                _ => {}
            }
        }
        assert_eq!(ids.len(), 3);
        socket.destroy().await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3317 (93629ad3): events still buffered when a connection
/// ends (an offline batch cut short) are delivered before the close, on a
/// `Socket::connect` socket too, with their durable-inbox receipts: the
/// message comes before `Closed`, and letting it go deletes its kept row.
#[tokio::test]
async fn buffered_events_are_delivered_before_the_close() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (listener, config) = listener().await;
        let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
        let (send_tx, send_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            send_rx.await.unwrap();
            // An offline stanza: online ones release the buffer as their
            // handler ends.
            let mut node = plaintext("BUFFERED", "held");
            node.attrs.insert("offline".into(), "1".into());
            peer.send(node).await;
            drop_rx.await.unwrap();
            drop(peer);
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(SHOULD).await.unwrap();
        // As during an offline batch.
        socket.buffer_events();
        send_tx.send(()).unwrap();
        assert_eq!(kept(&socket, 1).await, 1);
        assert!(socket.is_buffering_events());
        drop_tx.send(()).unwrap();
        server.await.unwrap();
        let mut order = vec![];
        timeout(SHOULD, async {
            loop {
                match events.recv().await.unwrap() {
                    Event::MessagesUpserted(upsert) => order.push(id(&upsert)),
                    Event::Connection(baileys_rs::socket::ConnectionState::Closed { .. }) => {
                        order.push("close".into());
                        break;
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(order, ["BUFFERED", "close"]);
        assert_eq!(kept(&socket, 0).await, 0);
    })
    .await
    .unwrap();
}

/// Early 7.4.0 E1: a message whose event no receiver took (nobody listened,
/// or the receiver went away unread) comes back on the next connect in the
/// same process, not only after a restart; one a receiver took and vetoed
/// still waits for the restart (see the first test).
#[tokio::test]
async fn a_message_no_receiver_took_comes_back_on_the_next_connect() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        // Nobody listens.
        let (socket, events, server) =
            connect(store.clone(), vec![plaintext("UNHEARD", "nobody")]).await;
        drop(events);
        assert_eq!(kept(&socket, 1).await, 1);
        finish(socket, server).await;
        let (socket, mut events, server) = connect(store.clone(), vec![]).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("UNHEARD".into(), true))
        );
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;

        // A receiver that stops reading at the close and is dropped after.
        let (socket, events, server) =
            connect(store.clone(), vec![plaintext("UNREAD", "left")]).await;
        assert_eq!(kept(&socket, 1).await, 1);
        finish(socket, server).await;
        drop(events);
        let (socket, mut events, server) = connect(store.clone(), vec![]).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("UNREAD".into(), true))
        );
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

/// Early 7.4.0 E1: a message left unread over several reconnects is replayed
/// on each and never given up for it; taken on the fifth, it's let go.
#[tokio::test]
async fn untaken_replays_are_no_failed_attempts() {
    timeout(Duration::from_secs(120), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (socket, events, server) =
            connect(store.clone(), vec![plaintext("PATIENT", "later")]).await;
        drop(events);
        assert_eq!(kept(&socket, 1).await, 1);
        finish(socket, server).await;
        for _ in 0..4 {
            let (socket, events, server) = connect(store.clone(), vec![]).await;
            drop(events);
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(socket.kept_messages().await.unwrap(), 1);
            finish(socket, server).await;
        }
        let (socket, mut events, server) = connect(store.clone(), vec![]).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("PATIENT".into(), true))
        );
        assert_eq!(kept(&socket, 0).await, 0);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

/// Early 7.4.0 E1: an event still waiting unread in a receiver of a socket
/// made with `Socket::new` across `disconnect` and `open` is not replayed:
/// only an event dropped untaken comes back.
#[tokio::test]
async fn an_event_still_waiting_in_a_receiver_is_not_replayed() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let (listener, mut config) = listener().await;
        config.reconnect = baileys_rs::reconnect::Reconnect::Off;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.send(plaintext("WAITING", "unread")).await;
            peer.closed().await;
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::new(config, store).unwrap();
        socket.open().await.unwrap();
        assert_eq!(kept(&socket, 1).await, 1);
        socket.disconnect().await.unwrap();
        socket.open().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            next_upsert(&mut events, SHOULD).await,
            Some(("WAITING".into(), false))
        );
        assert_eq!(
            next_upsert(&mut events, Duration::from_millis(300)).await,
            None
        );
        socket.destroy().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3604 with the durable inbox: a history notification the
/// caller didn't store comes back, but its chunk, kept in or recorded by the
/// credentials, is processed only once.
#[tokio::test]
async fn a_replayed_history_notification_is_not_processed_again() {
    timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp);
        paired(&store);
        let me = baileys_rs::jid::normalized_user(
            &store.load_credentials().unwrap().me.clone().unwrap().id,
        );
        let history = proto::HistorySync {
            sync_type: 3,
            conversations: vec![proto::Conversation {
                id: "200@s.whatsapp.net".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut zlib, &history.encode_to_vec()).unwrap();
        let message = proto::Message {
            protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                r#type: Some(
                    proto::message::protocol_message::Type::HistorySyncNotification as i32,
                ),
                history_sync_notification: Some(proto::message::HistorySyncNotification {
                    sync_type: Some(3),
                    initial_hist_bootstrap_inline_payload: Some(zlib.finish().unwrap()),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let stanza = BinaryNode::new("message")
            .attr("id", "HISTORY")
            .attr("from", me.as_str())
            .attr("t", "1700000000")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("plaintext")
                    .with_content(NodeContent::Bytes(message.encode_to_vec())),
            ]));
        let recorded = |store: &SqliteAuthStore| {
            store
                .load_credentials()
                .unwrap()
                .processed_history_messages
                .iter()
                .filter(|m| m.key.as_ref().and_then(|k| k.id.as_deref()) == Some("HISTORY"))
                .count()
        };
        // Processed and finished, but the caller couldn't store the message.
        let (socket, mut events, server) = connect(store.clone(), vec![stanza]).await;
        let mut sets = 0;
        let mut upserted = false;
        while !(upserted && sets == 1) {
            match events.recv().await.unwrap() {
                Event::MessagesUpserted(u) => {
                    assert_eq!(id(&u), "HISTORY");
                    drop(u.receipt.hold());
                    upserted = true;
                }
                Event::MessagingHistorySet(_) => sets += 1,
                _ => {}
            }
        }
        for _ in 0..400 {
            if recorded(&store) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(recorded(&store), 1);
        finish(socket, server).await;
        // The restart publishes it again, without a second chunk.
        let store = open(&temp);
        let (socket, mut events, server) = connect(store.clone(), vec![]).await;
        let mut replayed = false;
        drive(&mut events, |event| {
            match event {
                Event::MessagesReplayed(u) => {
                    assert_eq!(id(&u), "HISTORY");
                    replayed = true;
                }
                Event::MessagingHistorySet(_) => panic!("the chunk was processed again"),
                _ => {}
            }
            replayed
        })
        .await;
        assert!(replayed);
        assert_eq!(recorded(&store), 1);
        finish(socket, server).await;
    })
    .await
    .unwrap();
}

/// Upstream master #3604 with the durable inbox: a chunk whose connection
/// ended between its event and its receipt (here: its download finished
/// after the disconnect) is finished once after the next login. A
/// replacement connection in the same process records and confirms it
/// without a second set; after a restart nothing tells whether the caller
/// got the set, so it comes once more, and the kept message is replayed but
/// not processed a second time.
#[tokio::test]
async fn a_chunk_cut_off_by_the_close_is_finished_once_after_the_next_login() {
    timeout(Duration::from_secs(120), async {
        for restart in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let store = open(&temp);
            paired(&store);
            // Not a first sync, which would hold the resumed set for its app
            // state.
            let mut creds = store.load_credentials().unwrap();
            creds.account_sync_counter = 1;
            store.save_credentials(&creds).unwrap();
            let me = baileys_rs::jid::normalized_user(
                &store.load_credentials().unwrap().me.clone().unwrap().id,
            );
            let history = proto::HistorySync {
                sync_type: 3,
                conversations: vec![proto::Conversation {
                    id: "200@s.whatsapp.net".into(),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let message = proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(
                        proto::message::protocol_message::Type::HistorySyncNotification as i32,
                    ),
                    history_sync_notification: Some(proto::message::HistorySyncNotification {
                        sync_type: Some(3),
                        direct_path: Some("/v/history".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            };
            let stanza = BinaryNode::new("message")
                .attr("id", "CUT")
                .attr("from", me.as_str())
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("plaintext")
                        .with_content(NodeContent::Bytes(message.encode_to_vec())),
                ]));
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let downloader = {
                let gate = gate.clone();
                let history = history.clone();
                baileys_rs::history::Downloader::new(move |_| {
                    let gate = gate.clone();
                    let history = history.clone();
                    async move {
                        gate.acquire().await.unwrap().forget();
                        Ok(history)
                    }
                })
            };
            let (listener, mut config) = listener().await;
            config.history_downloader = Some(downloader);
            let (peers, mut accepted) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let _ = peers.send(Peer::accept(stream).await);
                }
            });
            let (socket, mut events) = Socket::new(config.clone(), store.clone()).unwrap();
            let opening = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = accepted.recv().await.unwrap();
            peer.send(BinaryNode::new("success")).await;
            opening.await.unwrap().unwrap();
            peer.send(stanza.clone()).await;
            // Kept and answered; its download waits.
            receipt_for(&mut peer, "CUT").await;
            socket.disconnect().await.unwrap();
            drop(peer);
            // The download ends after the connection did.
            gate.add_permits(1);
            let mut sets = 0;
            drive(&mut events, |event| {
                match event {
                    // The caller couldn't store it: the row stays.
                    Event::MessagesUpserted(u) => {
                        assert_eq!(id(&u), "CUT");
                        drop(u.receipt.hold());
                    }
                    Event::MessagingHistorySet(_) => sets += 1,
                    _ => {}
                }
                sets >= 1
            })
            .await;
            assert_eq!(sets, 1);
            let creds = store.load_credentials().unwrap();
            assert_eq!(creds.pending_history_messages.as_ref().unwrap().len(), 1);
            assert!(creds.processed_history_messages.is_empty());
            // Next login: the same socket, or a new process.
            let (socket, mut events, store) = if restart {
                socket.destroy().await.unwrap();
                drop(events);
                let store = open(&temp);
                gate.add_permits(10);
                let (socket, events) = Socket::new(config, store.clone()).unwrap();
                (socket, events, store)
            } else {
                (socket, events, store)
            };
            let opening = tokio::spawn({
                let socket = socket.clone();
                async move { socket.open().await }
            });
            let mut peer = accepted.recv().await.unwrap();
            peer.send(BinaryNode::new("success")).await;
            opening.await.unwrap().unwrap();
            // Same process: a new conversation chunk before the catch-up
            // ends. The cut-off chunk isn't recorded yet, but it was reported
            // in this session, so the new one isn't the latest.
            if !restart {
                gate.add_permits(1);
                peer.send(stanza.clone().attr("id", "SECOND")).await;
            }
            peer.send(
                BinaryNode::new("ib").with_content(NodeContent::Children(vec![
                    BinaryNode::new("offline").attr("count", "0"),
                ])),
            )
            .await;
            let mut replayed = 0;
            let mut sets = 0;
            let mut latest = vec![];
            drive(&mut events, |event| {
                match event {
                    Event::MessagesReplayed(u) => {
                        assert_eq!(id(&u), "CUT");
                        replayed += 1;
                    }
                    Event::MessagingHistorySet(set) => {
                        sets += 1;
                        latest.push(set.is_latest);
                    }
                    _ => {}
                }
                sets >= 1 && replayed >= usize::from(restart)
            })
            .await;
            // This process delivered the row already; a new one replays it.
            assert_eq!(replayed, usize::from(restart), "restart={restart}");
            // After a restart the cut-off chunk comes again, the first of
            // the new session; in the same process only the new chunk does.
            assert_eq!(sets, 1, "restart={restart}");
            assert_eq!(latest, [Some(restart)], "restart={restart}");
            // SECOND's receipt may come first.
            let receipt = timeout(SHOULD, async {
                loop {
                    let node = peer.read().await;
                    if node.tag == "receipt"
                        && node.attrs.get("type").is_some_and(|t| t == "hist_sync")
                        && node.attrs["id"] == "CUT"
                    {
                        return;
                    }
                }
            })
            .await;
            assert!(receipt.is_ok(), "restart={restart}");
            for _ in 0..400 {
                if store.load_credentials().unwrap().pending_history_messages == Some(vec![]) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let creds = store.load_credentials().unwrap();
            assert_eq!(creds.pending_history_messages, Some(vec![]));
            assert_eq!(
                creds
                    .processed_history_messages
                    .iter()
                    .filter(|m| m.key.as_ref().and_then(|k| k.id.as_deref()) == Some("CUT"))
                    .count(),
                1
            );
            socket.destroy().await.unwrap();
        }
    })
    .await
    .unwrap();
}
