#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    messages, proto,
    signal::direct,
    socket::{Config, RelayOptions, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn store(temp: &tempfile::TempDir) -> SqliteAuthStore {
    let store = SqliteAuthStore::open(temp.path()).unwrap();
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
    store
}
fn receiver() -> (SqliteAuthStore, direct::Repository, direct::Bundle) {
    let store = SqliteAuthStore::in_memory().unwrap();
    let c = store.load_credentials().unwrap();
    let bundle = direct::Bundle {
        registration_id: c.registration_id.into(),
        identity: crypto::signal_public_key(&c.signed_identity_key.public)
            .unwrap()
            .to_vec(),
        signed: direct::PublicPreKey {
            id: c.signed_pre_key.key_id,
            public: crypto::signal_public_key(&c.signed_pre_key.key_pair.public)
                .unwrap()
                .to_vec(),
        },
        signature: c.signed_pre_key.signature.clone(),
        pre_key: None,
    };
    (store.clone(), direct::Repository::new(store), bundle)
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
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(2),
        initialize_session: false,
        ..Default::default()
    };
    (listener, config)
}
fn options(id: &str) -> RelayOptions {
    RelayOptions {
        message_id: Some(id.into()),
        ..Default::default()
    }
}
fn plaintext(repo: &direct::Repository, me: &str, enc: &BinaryNode) -> proto::Message {
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(bytes)) = &enc.content else {
        panic!("missing bytes")
    };
    let bytes = repo.decrypt(me, kind, bytes).unwrap();
    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap()
}

type Lists = std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, Vec<u16>>>>;
/// The server's answer to a device query, from `lists`.
fn devices_reply(query: &BinaryNode, lists: &Lists) -> BinaryNode {
    let lists = lists.lock().unwrap();
    let users = query
        .child("usync")
        .unwrap()
        .child("list")
        .unwrap()
        .children("user")
        .map(|user| {
            let jid = user.attrs["jid"].clone();
            let devices = lists
                .get(&jid)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|id| {
                    BinaryNode::new("device")
                        .attr("id", id.to_string())
                        .attr("key-index", if id == 0 { "0" } else { "1" })
                })
                .collect();
            BinaryNode::new("user")
                .attr("jid", &jid)
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("devices").with_content(NodeContent::Children(vec![
                        BinaryNode::new("device-list").with_content(NodeContent::Children(devices)),
                    ])),
                ]))
        })
        .collect();
    BinaryNode::new("iq")
        .attr("id", &query.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                BinaryNode::new("list").with_content(NodeContent::Children(users)),
            ])),
        ]))
}
fn is_usync(node: &BinaryNode) -> bool {
    node.tag == "iq" && node.attrs.get("xmlns").map(String::as_str) == Some("usync")
}
fn ack(message: &BinaryNode, extra: &[(&str, &str)]) -> BinaryNode {
    let mut ack = BinaryNode::new("ack")
        .attr("class", "message")
        .attr("id", &message.attrs["id"])
        .attr("from", &message.attrs["to"]);
    for (k, v) in extra {
        ack = ack.attr(*k, *v);
    }
    ack
}

/// Upstream master #3483 with `Config::send_to_missed_devices`: an ack with
/// a `phash` makes the send look both device lists up again and send the
/// message, with `device_fanout="false"`, only to the device it missed; an
/// error ack of the first send then marks nothing failed. Without the flag,
/// the `phash` changes nothing.
#[tokio::test]
async fn a_phash_ack_sends_the_message_to_the_devices_it_missed() {
    // (flag, the phash ack also carries an error, the send waits for its ack)
    for (enabled, errored, waits) in [
        (true, false, false),
        (false, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let store = store(&temp);
            let me = store
                .load_credentials()
                .unwrap()
                .me_id()
                .unwrap()
                .to_owned();
            let (_bob1_store, bob1, bundle1) = receiver();
            let (_bob2_store, bob2, bundle2) = receiver();
            let sending = direct::Repository::new(store.clone());
            sending.inject_session("800:1@lid", &bundle1).unwrap();
            sending.inject_session("800:2@lid", &bundle2).unwrap();
            let (listener, mut config) = listener().await;
            config.send_to_missed_devices = enabled;
            let lists: Lists = Default::default();
            lists.lock().unwrap().extend([
                ("987654@lid".to_owned(), vec![7]),
                ("800@lid".to_owned(), vec![1]),
            ]);
            let server_lists = lists.clone();
            let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                    .await;
                assert!(peer.read().await.child("unified_session").is_some());
                let mut usyncs = 0;
                let mut first = None;
                loop {
                    let node = peer.read().await;
                    if is_usync(&node) {
                        usyncs += 1;
                        let reply = devices_reply(&node, &server_lists);
                        peer.send(reply).await;
                    } else if node.tag == "message" {
                        sent_tx.send((usyncs, node.clone())).unwrap();
                        if first.is_none() {
                            // A device linked since the send looked.
                            server_lists
                                .lock()
                                .unwrap()
                                .insert("800@lid".into(), vec![1, 2]);
                            let extra: &[(&str, &str)] = if errored {
                                &[("phash", "2:abc"), ("error", "479")]
                            } else {
                                &[("phash", "2:abc")]
                            };
                            peer.send(ack(&node, extra)).await;
                            first = Some(node);
                            if enabled && !errored {
                                continue;
                            }
                            // Nothing else may follow: no lookup, no resend.
                            let quiet = tokio::time::Instant::now() + Duration::from_millis(300);
                            while let Ok(node) = tokio::time::timeout_at(quiet, peer.read()).await {
                                assert!(
                                    !is_usync(&node) && node.tag != "message",
                                    "unexpected {node:?}"
                                );
                                if node.tag == "iq" {
                                    peer.result(&node).await;
                                }
                            }
                        } else {
                            peer.send(ack(&node, &[])).await;
                        }
                        // An error ack for the first send, after any resend.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        peer.send(ack(first.as_ref().unwrap(), &[("error", "479")]))
                            .await;
                        break;
                    } else if node.tag == "iq" {
                        peer.result(&node).await;
                    }
                }
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let id = socket
                .relay_message(
                    "800@lid",
                    proto::Message {
                        conversation: Some("hello".into()),
                        ..Default::default()
                    },
                    RelayOptions {
                        await_server_ack: waits,
                        ..options("MISSED")
                    },
                )
                .await
                .unwrap_or_else(|error| {
                    assert!(waits && errored, "{error:?}");
                    "MISSED".into()
                });
            let (usyncs, first) = sent_rx.recv().await.unwrap();
            assert_eq!(usyncs, 1);
            let to: Vec<_> = first
                .child("participants")
                .unwrap()
                .children("to")
                .map(|to| to.attrs["jid"].clone())
                .collect();
            assert_eq!(to, ["800:1@lid"]);
            assert!(!first.attrs.contains_key("device_fanout"));
            if !enabled || errored {
                assert!(
                    timeout(Duration::from_millis(300), sent_rx.recv())
                        .await
                        .is_err(),
                    "no second send without the flag"
                );
            } else {
                let (usyncs, second) = sent_rx.recv().await.unwrap();
                // A fresh lookup came first (our own list, which holds only
                // this device, is never cached and is asked for each time).
                assert!(usyncs >= 2, "{usyncs}");
                assert_eq!(second.attrs["id"], id);
                assert_eq!(second.attrs["device_fanout"], "false");
                let to: Vec<_> = second
                    .child("participants")
                    .unwrap()
                    .children("to")
                    .collect();
                assert_eq!(to.len(), 1, "{second:?}");
                assert_eq!(to[0].attrs["jid"], "800:2@lid");
                assert_eq!(
                    plaintext(&bob2, &me, to[0].child("enc").unwrap())
                        .conversation
                        .as_deref(),
                    Some("hello")
                );
                let _ = &bob1;
            }
            // The error ack marks the message failed only when it wasn't
            // sent to the missed devices.
            let failed = timeout(Duration::from_millis(300), async {
                loop {
                    if let Ok(baileys_rs::socket::Event::MessageUpdates(updates)) =
                        events.recv().await
                        && updates
                            .iter()
                            .any(|u| u.key.id.as_deref() == Some(id.as_str()))
                    {
                        break;
                    }
                }
            })
            .await
            .is_ok();
            assert_eq!(failed, !enabled || errored);
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// Upstream master #3483: a `devices` notification with an `<update>` and no
/// devices drops the cached list of its sender, and with a `hash` the lists
/// of the accounts with that contact hash; the next send looks them up.
#[tokio::test]
async fn a_device_update_without_devices_drops_the_cached_lists() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (_b1, _bob1, bundle1) = receiver();
        let (_b2, _bob2, bundle2) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending.inject_session("800:1@lid", &bundle1).unwrap();
        sending.inject_session("801:1@lid", &bundle2).unwrap();
        let (listener, config) = listener().await;
        let lists: Lists = Default::default();
        lists.lock().unwrap().extend([
            ("987654@lid".to_owned(), vec![7]),
            ("800@lid".to_owned(), vec![1]),
            ("801@lid".to_owned(), vec![1]),
        ]);
        let (asked_tx, mut asked_rx) = tokio::sync::mpsc::unbounded_channel();
        let (notify_tx, mut notify_rx) = tokio::sync::mpsc::unbounded_channel::<BinaryNode>();
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            for round in 0..4 {
                loop {
                    let node = peer.read().await;
                    if is_usync(&node) {
                        for user in node
                            .child("usync")
                            .unwrap()
                            .child("list")
                            .unwrap()
                            .children("user")
                        {
                            asked_tx.send((round, user.attrs["jid"].clone())).unwrap();
                        }
                        let reply = devices_reply(&node, &lists);
                        peer.send(reply).await;
                    } else if node.tag == "message" {
                        peer.send(ack(&node, &[])).await;
                        sent_tx.send(()).unwrap();
                        break;
                    } else if node.tag == "iq" {
                        peer.result(&node).await;
                    }
                }
                if round == 1 {
                    // Both lists are cached now.
                    let notification = notify_rx.recv().await.unwrap();
                    peer.send(notification).await;
                    loop {
                        let node = peer.read().await;
                        if node.tag == "ack" {
                            break;
                        }
                        if node.tag == "iq" {
                            peer.result(&node).await;
                        }
                    }
                    sent_tx.send(()).unwrap();
                }
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let send = |to: &'static str, id: &'static str| {
            let socket = socket.clone();
            async move {
                socket
                    .relay_message(
                        to,
                        proto::Message {
                            conversation: Some("hi".into()),
                            ..Default::default()
                        },
                        options(id),
                    )
                    .await
                    .unwrap();
            }
        };
        send("800@lid", "A1").await;
        sent_rx.recv().await.unwrap();
        send("801@lid", "B1").await;
        sent_rx.recv().await.unwrap();
        notify_tx
            .send(
                BinaryNode::new("notification")
                    .attr("type", "devices")
                    .attr("id", "N1")
                    .attr("from", "800@lid")
                    .attr("t", "1700000000")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("update")
                            .attr("hash", baileys_rs::devices::contact_hash("801")),
                    ])),
            )
            .unwrap();
        sent_rx.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        send("800@lid", "A2").await;
        sent_rx.recv().await.unwrap();
        send("801@lid", "B2").await;
        sent_rx.recv().await.unwrap();
        let mut asked = vec![];
        while let Ok(item) = asked_rx.try_recv() {
            if item.1 != "987654@lid" {
                asked.push(item);
            }
        }
        assert_eq!(
            asked,
            [
                (0, "800@lid".to_owned()),
                (1, "801@lid".to_owned()),
                (2, "800@lid".to_owned()),
                (3, "801@lid".to_owned()),
            ]
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
