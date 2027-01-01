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
    time::{Duration, timeout},
};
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
fn stanza(id: &str, from: &str, content: proto::Message) -> BinaryNode {
    BinaryNode::new("message")
        .attr("id", id)
        .attr("from", from)
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("plaintext").with_content(NodeContent::Bytes(content.encode_to_vec())),
        ]))
}
async fn upsert(events: &mut tokio::sync::broadcast::Receiver<Event>) -> messages::own::Upsert {
    timeout(Duration::from_secs(3), async {
        loop {
            if let Event::MessagesUpserted(value) = events.recv().await.unwrap() {
                return value;
            }
        }
    })
    .await
    .unwrap()
}
fn sender_for(creds: &Credentials, pre_key: Option<direct::PublicPreKey>) -> direct::Repository {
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
                pre_key,
            },
        )
        .unwrap();
    sender
}
#[tokio::test]
async fn automatic_signal_decryption_orders_receipts_keys_upserts_and_chat_effects() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let creds = auth.load_credentials().unwrap();
        auth.set(&[KeyMutation::put(
            "200",
            KeyValue::DeviceList(vec!["1".into()]),
        )])
        .unwrap();
        let sender = sender_for(&creds, None);
        let text = proto::Message {
            conversation: Some("received over Signal".into()),
            ..Default::default()
        };
        let reaction = proto::Message {
            reaction_message: Some(proto::message::ReactionMessage {
                key: Some(proto::MessageKey {
                    remote_jid: Some(creds.me_id().unwrap().into()),
                    from_me: Some(false),
                    id: Some("TARGET".into()),
                    ..Default::default()
                }),
                text: Some("👍".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut nodes = vec![];
        for (id, content) in [("FIRST", &text), ("SECOND", &reaction)] {
            let encrypted = sender
                .encrypt(creds.me_id().unwrap(), &messages::encode(content).unwrap())
                .unwrap();
            let mut node = BinaryNode::new("message")
                .attr("id", id)
                .attr("from", "200:1@s.whatsapp.net")
                .attr("t", "1700000000")
                .attr("notify", "Alice")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("enc")
                        .attr(
                            "type",
                            if encrypted.kind == direct::MessageType::PreKey {
                                "pkmsg"
                            } else {
                                "msg"
                            },
                        )
                        .with_content(NodeContent::Bytes(encrypted.ciphertext)),
                ]));
            if id == "SECOND" {
                node = node.attr("sender_lid", "2000@lid").attr("offline", "1");
            }
            nodes.push(node);
        }
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert_eq!(peer.read().await.tag, "ib");
            peer.send_many(&nodes).await;
            for id in ["FIRST", "SECOND"] {
                let receipt = peer.read().await;
                assert_eq!(receipt.tag, "receipt");
                assert_eq!(receipt.attrs["id"], id);
                assert_eq!(receipt.attrs["type"], "inactive");
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        // Online stanzas are buffered, so consolidation publishes the chat update
        // before the upsert that caused it.
        let mut unread = false;
        let first = loop {
            match events.recv().await.unwrap() {
                Event::ChatsUpdated(values) => {
                    assert_eq!(values[0].unread_count, Some(1));
                    unread = true;
                }
                Event::MessagesUpserted(value) => break value,
                _ => {}
            }
        };
        assert_eq!(first.kind, messages::own::UpsertKind::Notify);
        assert_eq!(first.messages[0].message.as_ref(), Some(&text));
        assert_eq!(
            first.messages[0]
                .key
                .as_ref()
                .unwrap()
                .remote_jid
                .as_deref(),
            Some("200@s.whatsapp.net")
        );
        let mut contacts = false;
        let mut second = None;
        let mut reactions = None;
        while !(contacts && unread && second.is_some() && reactions.is_some()) {
            match events.recv().await.unwrap() {
                Event::ContactsUpdated(values) => {
                    assert_eq!(values[0].notify.as_deref(), Some("Alice"));
                    contacts = true;
                }
                Event::ChatsUpdated(values) => {
                    assert_eq!(values[0].unread_count, Some(1));
                    unread = true;
                }
                Event::MessagesUpserted(value) => second = Some(value),
                Event::MessageReactions(values) => reactions = Some(values),
                _ => {}
            }
        }
        let second = second.unwrap();
        assert_eq!(second.kind, messages::own::UpsertKind::Append);
        assert_eq!(
            second
                .metadata_for(0)
                .unwrap()
                .key_metadata
                .remote_jid_alt
                .as_deref(),
            Some("2000@lid")
        );
        let values = reactions.unwrap();
        let key = values[0].key.as_ref().unwrap();
        assert_eq!(key.from_me, Some(true));
        assert_eq!(key.remote_jid.as_deref(), Some("200@s.whatsapp.net"));
        // 7.0.2 (GHSA-mchp-4q3r-rw7m): received messages stay out of the retry
        // cache, or a forged retry receipt could get them re-sent as our own.
        assert!(
            socket
                .message_retry_manager()
                .unwrap()
                .get_recent_message("200:1@s.whatsapp.net", "SECOND")
                .unwrap()
                .is_none()
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn automatic_failures_nacks_retry_and_newsletter_processing_keep_queries_responsive() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let (listener, mut config) = listener().await;
        config.retry_request_delay = Duration::from_millis(150);
        config.max_msg_retry_count = 1;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert_eq!(peer.read().await.tag, "ib");
            let secret = BinaryNode::new("message")
                .attr("id", "SECRET")
                .attr("from", "200@s.whatsapp.net")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("enc").attr("type", "msmsg"),
                ]));
            peer.send(secret).await;
            assert_eq!(peer.read().await.attrs["error"], "495");
            peer.send(
                BinaryNode::new("message")
                    .attr("id", "MALFORMED")
                    .attr("from", "bad")
                    .attr("t", "1"),
            )
            .await;
            assert_eq!(peer.read().await.attrs["error"], "500");
            let failure = BinaryNode::new("message")
                .attr("id", "RETRY")
                .attr("from", "200:1@s.whatsapp.net")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("enc")
                        .attr("type", "msg")
                        .with_content(NodeContent::Bytes(vec![0])),
                ]));
            peer.send(failure.clone()).await;
            let mut query = false;
            let mut retry = false;
            while !query || !retry {
                let n = peer.read().await;
                if n.tag == "iq" {
                    assert!(n.child("probe").is_some());
                    peer.result(&n).await;
                    query = true;
                } else {
                    assert_eq!(n.tag, "receipt");
                    assert_eq!(n.attrs["type"], "retry");
                    // SignalErrorInvalidMessage
                    assert_eq!(n.child("retry").unwrap().attrs["error"], "4");
                    retry = true;
                }
            }
            // The receipt was the answer, so the next node is the ack of the
            // same message past the retry limit, which gets no receipt: a
            // plain ack since upstream 7.3.0 (9cb5a16c), no error 500.
            peer.send(failure).await;
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "RETRY");
            assert!(!ack.attrs.contains_key("error"), "{ack:?}");
            let news = stanza(
                "NEWS",
                "channel@newsletter",
                proto::Message {
                    conversation: Some("newsletter".into()),
                    ..Default::default()
                },
            )
            .attr("offline", "1")
            .attr("server_id", "123");
            peer.send(news).await;
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "NEWS");
            assert!(!ack.attrs.contains_key("error"));
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        timeout(Duration::from_secs(2), async {
            loop {
                if let Event::Node(n) = events.recv().await.unwrap()
                    && n.attrs.get("id").is_some_and(|id| id == "RETRY")
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
                None,
            )
            .await
            .unwrap();
        for _ in 0..2 {
            let failed = upsert(&mut events).await;
            assert_eq!(
                failed.messages[0].message_stub_type,
                Some(proto::web_message_info::StubType::Ciphertext as i32)
            );
        }
        let news = upsert(&mut events).await;
        assert_eq!(news.kind, messages::own::UpsertKind::Append);
        assert_eq!(
            news.metadata[0].key_metadata.server_id.as_deref(),
            Some("123")
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn manual_dispatch_and_self_pushname_updates_use_persistent_actor_credentials() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let (listener, mut config) = listener().await;
        config.process_messages = false;
        let me = auth.load_credentials().unwrap().me_id().unwrap().to_owned();
        let from = baileys_rs::jid::encode(
            &baileys_rs::jid::Jid::parse(&me).unwrap().user,
            "s.whatsapp.net",
            Some(2),
            None,
        );
        let node = stanza(
            "OWN",
            &from,
            proto::Message {
                conversation: Some("own device".into()),
                ..Default::default()
            },
        )
        .attr("recipient", "200@s.whatsapp.net")
        // Upstream #3267: in our own message the recipient's LID comes from
        // `peer_recipient_lid`; `sender_lid` would be ours.
        .attr("peer_recipient_lid", "2000@lid")
        .attr("notify", "New Name");
        let device = from.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert_eq!(peer.read().await.tag, "ib");
            peer.send(node).await;
            // The new push name goes to the server.
            let mut sent = [peer.read().await, peer.read().await];
            sent.sort_by(|a, b| a.tag.cmp(&b.tag));
            assert_eq!(sent[0].tag, "presence");
            assert_eq!(
                sent[0].attrs.get("name").map(String::as_str),
                Some("New Name")
            );
            // Upstream 7.4.0 (#3642): with the availability last announced.
            assert!(sent[0].attrs.contains_key("type"), "{:?}", sent[0]);
            assert_eq!(sent[0].attrs.len(), 2);
            assert_eq!(sent[1].tag, "receipt");
            assert_eq!(sent[1].attrs["type"], "sender");
            // Upstream 7.2.3 (#3140): a PN chat's sender receipt also names the device.
            assert_eq!(sent[1].attrs["to"], device);
            assert_eq!(sent[1].attrs["recipient"], "200@s.whatsapp.net");
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let node = loop {
            if let Event::Node(node) = events.recv().await.unwrap()
                && node.tag == "message"
            {
                break node;
            }
        };
        assert!(
            timeout(Duration::from_millis(20), upsert(&mut events))
                .await
                .is_err()
        );
        socket.handle_message(&node).await.unwrap();
        let received = upsert(&mut events).await;
        assert_eq!(
            received.messages[0].key.as_ref().unwrap().from_me,
            Some(true)
        );
        assert_eq!(
            auth.load_credentials()
                .unwrap()
                .me
                .as_ref()
                .unwrap()
                .name
                .as_deref(),
            Some("New Name")
        );
        assert_eq!(
            direct::Repository::new(auth.clone())
                .lid_mapping()
                .get_lid_for_pn("200@s.whatsapp.net")
                .unwrap()
                .as_deref(),
            Some("2000@lid")
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn status_stanzas_are_received_receipted_and_acked() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let (listener, config) = listener().await;
        let status = |id: &str, t: &str, text: Option<&str>| {
            let children = text.map(|text| {
                let content = proto::Message {
                    conversation: Some(text.into()),
                    ..Default::default()
                };
                BinaryNode::new("plaintext")
                    .with_content(NodeContent::Bytes(content.encode_to_vec()))
            });
            BinaryNode::new("status")
                .attr("id", id)
                .attr("from", "status@broadcast")
                .attr("participant", "100000000000000@lid")
                .attr("type", "text")
                .attr("t", t)
                .with_content(NodeContent::Children(children.into_iter().collect()))
        };
        let live = status("LIVE", "1700000000", Some("live"));
        let offline = status("OFFLINE", "1700000000", Some("offline")).attr("offline", "1");
        let empty = status("EMPTY", "1700000000", None);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert_eq!(peer.read().await.tag, "ib");
            for (node, id) in [(live, "LIVE"), (offline, "OFFLINE")] {
                peer.send(node).await;
                let receipt = peer.read().await;
                assert_eq!(receipt.tag, "receipt");
                assert_eq!(receipt.attrs["id"], id);
                assert_eq!(receipt.attrs["to"], "status@broadcast");
                assert_eq!(receipt.attrs["participant"], "100000000000000@lid");
            }
            // An old status with nothing to decrypt is acked directly.
            peer.send(empty).await;
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "EMPTY");
            assert_eq!(ack.attrs["class"], "status");
            assert_eq!(ack.attrs["to"], "status@broadcast");
            assert_eq!(ack.attrs["participant"], "100000000000000@lid");
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        for (id, kind) in [
            ("LIVE", messages::own::UpsertKind::Notify),
            ("OFFLINE", messages::own::UpsertKind::Append),
        ] {
            let update = upsert(&mut events).await;
            assert_eq!(update.kind, kind);
            let key = update.messages[0].key.as_ref().unwrap();
            assert_eq!(key.id.as_deref(), Some(id));
            assert_eq!(key.remote_jid.as_deref(), Some("status@broadcast"));
            assert_eq!(key.participant.as_deref(), Some("100000000000000@lid"));
            assert_ne!(key.from_me, Some(true));
            let content = update.messages[0].message.as_ref().unwrap();
            assert_eq!(
                content.conversation.as_deref(),
                Some(id.to_lowercase().as_str())
            );
        }
        // Let the server read the last ack before closing.
        tokio::time::sleep(Duration::from_millis(300)).await;
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream 7.2.3 (#3143): a decrypted message is published even when its delivery
/// receipt can't be sent, here because the connection closed first.
#[tokio::test]
async fn a_message_whose_receipt_fails_is_still_published() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let (listener, mut config) = listener().await;
        config.process_messages = false;
        let node = stanza(
            "LATE",
            "200@s.whatsapp.net",
            proto::Message {
                conversation: Some("receipt fails".into()),
                ..Default::default()
            },
        );
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert_eq!(peer.read().await.tag, "ib");
            peer.send(node).await;
            // The connection ends before the message is handled.
        });
        let (socket, mut events) = Socket::connect(config, auth).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let node = loop {
            if let Event::Node(node) = events.recv().await.unwrap()
                && node.tag == "message"
            {
                break node;
            }
        };
        server.await.unwrap();
        loop {
            if let Event::Connection(baileys_rs::socket::ConnectionState::Closed { .. }) =
                events.recv().await.unwrap()
            {
                break;
            }
        }
        socket.handle_message(&node).await.unwrap();
        let received = upsert(&mut events).await;
        assert_eq!(
            received.messages[0].key.as_ref().unwrap().id.as_deref(),
            Some("LATE")
        );
    })
    .await
    .unwrap();
}

/// Upstream master (ddf6a96b), with `Config::decrypt_addons`: our phone's copy
/// of what we sent Meta AI is upserted in the bot's chat, where its reply
/// looks for it. With the flag off it stays in our own chat, as in 7.3.1.
#[tokio::test]
async fn our_copy_of_a_message_to_meta_ai_is_in_the_bots_chat_with_decrypt_addons() {
    for decrypt_addons in [true, false] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let auth = store(&temp);
            let (listener, mut config) = listener().await;
            config.decrypt_addons = decrypt_addons;
            let me = auth.load_credentials().unwrap().me_id().unwrap().to_owned();
            let phone = baileys_rs::jid::encode(
                &baileys_rs::jid::Jid::parse(&me).unwrap().user,
                "s.whatsapp.net",
                None,
                None,
            );
            let node = stanza(
                "PROMPT",
                &phone,
                proto::Message {
                    conversation: Some("hi Meta AI".into()),
                    ..Default::default()
                },
            )
            .attr("recipient", "867051314767696@bot");
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                assert_eq!(peer.read().await.tag, "ib");
                peer.send(node).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let received = upsert(&mut events).await;
            let key = received.messages[0].key.as_ref().unwrap();
            assert_eq!(key.from_me, Some(true));
            let expected = if decrypt_addons {
                "867051314767696@bot".to_owned()
            } else {
                phone.clone()
            };
            assert_eq!(key.remote_jid.as_deref(), Some(expected.as_str()));
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// The receiver of a fixture handshake (`scripts/generate-small-batch-fixtures.mjs`).
fn prekey_case(name: &str) -> (serde_json::Value, SqliteAuthStore, BinaryNode) {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/small_batch.json")).unwrap();
    let case = fixture["prekey"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap()
        .clone();
    let keys = &case["receiver"];
    let pair =
        |v: &serde_json::Value| KeyPair::from_private(hex(v.as_str().unwrap()).try_into().unwrap());
    // A linked device (the retry receipt carries its identity) with the
    // fixture's keys.
    let temp = tempfile::tempdir().unwrap();
    let mut creds = store(&temp).load_credentials().unwrap();
    let store = SqliteAuthStore::in_memory().unwrap();
    creds.signed_identity_key = pair(&keys["identity"]);
    creds.signed_pre_key = baileys_rs::crypto::SignedKeyPair {
        key_pair: pair(&keys["signed"]),
        signature: hex(keys["signature"].as_str().unwrap()),
        key_id: keys["signedId"].as_u64().unwrap() as u32,
        timestamp_s: None,
    };
    creds.registration_id = keys["registration"].as_u64().unwrap() as u16;
    creds.me = Some(Contact {
        id: fixture["me"].as_str().unwrap().into(),
        lid: Some(fixture["meLid"].as_str().unwrap().into()),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    if let Some(private) = case["prekeyPrivate"].as_str() {
        store
            .set(&[KeyMutation::put(
                "1",
                KeyValue::PreKey(KeyPair::from_private(hex(private).try_into().unwrap())),
            )])
            .unwrap();
    }
    let stanza = &case["stanza"];
    let mut node = BinaryNode::new("message");
    for (name, value) in stanza["attrs"].as_object().unwrap() {
        node.attrs
            .insert(name.clone(), value.as_str().unwrap().to_owned());
    }
    let mut children = vec![
        BinaryNode::new("enc")
            .attr("type", stanza["type"].as_str().unwrap())
            .attr("v", "2")
            .with_content(NodeContent::Bytes(hex(stanza["ciphertext"]
                .as_str()
                .unwrap()))),
    ];
    if let Some(scope) = stanza["scope"].as_str() {
        children.push(BinaryNode::new("meta").attr("session_scope", scope));
    }
    node.content = Some(NodeContent::Children(children));
    (case, store, node)
}

/// Upstream answers a handshake whose one-time pre-key is gone with a retry
/// receipt (7.3.1; 7.0.2 too), and emits its CIPHERTEXT stub, in a chat
/// and for a status on its status session. A message key used twice is
/// NACKed 487.
#[tokio::test]
async fn a_handshake_without_its_pre_key_is_retried() {
    use baileys_rs::messages::status::StatusSessionMode;
    for (name, sends) in [("chat", 1), ("status", 1), ("chat-with-prekey", 2)] {
        timeout(Duration::from_secs(8), async {
            let (case, store, mut node) = prekey_case(name);
            // A status over a day old gets no retry, as upstream; this one is new.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            node.attrs.insert("t".into(), now.to_string());
            let (listener, mut config) = listener().await;
            config.retry_request_delay = Duration::from_millis(10);
            config.status_session_mode = StatusSessionMode::Receiver;
            let (done, answered) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                assert_eq!(peer.read().await.tag, "ib");
                let mut answers = vec![];
                for _ in 0..sends {
                    peer.send(node.clone()).await;
                    loop {
                        let n = peer.read().await;
                        if n.tag == "iq" {
                            peer.result(&n).await;
                            continue;
                        }
                        answers.push(n);
                        break;
                    }
                }
                done.send(answers).unwrap();
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let answers = answered.await.unwrap();
            let upserted = timeout(Duration::from_millis(300), upsert(&mut events))
                .await
                .ok();
            socket.close().await.unwrap();
            server.await.unwrap();
            let last = answers.last().unwrap();
            match name {
                "chat-with-prekey" => {
                    // Delivered once; the redelivery's message key is used.
                    assert_eq!(answers[0].tag, "receipt", "{answers:?}");
                    assert_eq!(last.tag, "ack", "{answers:?}");
                    assert_eq!(last.attrs["error"], "487");
                }
                _ => {
                    assert_eq!(last.tag, "receipt", "{name}: {last:?}");
                    assert_eq!(last.attrs["type"], "retry");
                    // No reason: WhatsApp Web reports none for this error.
                    assert!(!last.child("retry").unwrap().attrs.contains_key("error"));
                    // Upstream 7.3.1's own stub (the fixture's).
                    let upsert = upserted.expect("the stub is emitted");
                    assert_eq!(
                        serde_json::json!(upsert.messages[0].message_stub_parameters),
                        case["stubParameters"]
                    );
                }
            }
        })
        .await
        .unwrap();
    }
}

/// Upstream master #3547: when moving a sender's sessions to its LID fails
/// and that LID was already stored for the sender's number, the message is
/// still decrypted and delivered. For a sender whose number is unmapped, or
/// mapped to another LID, the failure ends the message, and no pair is
/// stored, so the next message is refused as well.
#[tokio::test]
async fn a_failed_session_move_of_a_known_sender_keeps_the_message() {
    for stored in [Some("2000@lid"), None, Some("3000@lid")] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let auth = store(&temp);
            let repository = direct::Repository::new(auth.clone());
            let mapping = repository.lid_mapping();
            if let Some(lid) = stored {
                mapping
                    .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                        lid: lid.into(),
                        pn: "200@s.whatsapp.net".into(),
                    }])
                    .unwrap();
            }
            // A device list the move can't read makes it fail.
            rusqlite::Connection::open(auth.path().unwrap())
                .unwrap()
                .execute(
                    "INSERT INTO signal_keys (category,id,data) VALUES ('device-list','200',x'00')",
                    [],
                )
                .unwrap();
            let (listener, config) = listener().await;
            let nodes: Vec<_> = ["MOVE1", "MOVE2"]
                .into_iter()
                .map(|id| {
                    stanza(
                        id,
                        "2000@lid",
                        proto::Message {
                            conversation: Some("still here".into()),
                            ..Default::default()
                        },
                    )
                    .attr("sender_pn", "200@s.whatsapp.net")
                })
                .collect();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                for node in nodes {
                    peer.send(node).await;
                }
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let mut received = vec![];
            while let Ok(upsert) = timeout(Duration::from_millis(1500), upsert(&mut events)).await {
                received.push(
                    upsert.messages[0]
                        .key
                        .as_ref()
                        .and_then(|k| k.id.clone())
                        .unwrap_or_default(),
                );
            }
            if stored == Some("2000@lid") {
                assert_eq!(received, ["MOVE1", "MOVE2"]);
            } else {
                assert!(received.is_empty(), "{stored:?}: {received:?}");
                assert_eq!(
                    mapping
                        .get_lid_for_pn("200@s.whatsapp.net")
                        .unwrap()
                        .as_deref(),
                    stored
                );
            }
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// Upstream #3267: a message naming its sender's LID stores the pair only
/// once the session moved, so a move that failed is tried again by the
/// next message; a hosted LID counts as a LID.
#[tokio::test]
async fn a_lid_learned_from_a_message_is_stored_after_the_move() {
    for (lid, broken) in [
        ("2000@lid", true),
        ("2000@lid", false),
        ("2000@hosted.lid", false),
    ] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let auth = store(&temp);
            let repository = direct::Repository::new(auth.clone());
            let mapping = repository.lid_mapping();
            // A session of the number, to move to the LID.
            let session: serde_json::Value = serde_json::from_str::<serde_json::Value>(
                include_str!("fixtures/migration.json"),
            )
            .unwrap()["cases"][0]["data"]["session"]["100.0"]
                .clone();
            if !broken {
                auth.set(&[
                    KeyMutation::put("200", KeyValue::DeviceList(vec!["0".into()])),
                    KeyMutation::put("200.0", KeyValue::Session(session)),
                ])
                .unwrap();
            }
            if broken {
                rusqlite::Connection::open(auth.path().unwrap())
                    .unwrap()
                    .execute(
                        "INSERT INTO signal_keys (category,id,data) VALUES ('device-list','200',x'00')",
                        [],
                    )
                    .unwrap();
            }
            let (listener, config) = listener().await;
            let node = stanza(
                "LEARN1",
                "200@s.whatsapp.net",
                proto::Message {
                    conversation: Some("hi".into()),
                    ..Default::default()
                },
            )
            .attr("sender_lid", lid);
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                peer.send(node).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let received = timeout(Duration::from_millis(1500), upsert(&mut events))
                .await
                .is_ok();
            assert_eq!(received, !broken, "{lid}");
            let stored = mapping.get_pn_for_lid(lid).unwrap();
            if broken {
                assert_eq!(stored, None);
            } else {
                let expected = if lid.ends_with("@hosted.lid") {
                    "200:0@hosted"
                } else {
                    "200:0@s.whatsapp.net"
                };
                assert_eq!(stored.as_deref(), Some(expected), "{lid}");
                let sessions = auth
                    .transaction(|tx| tx.key_ids(KeyCategory::Session))
                    .unwrap();
                assert!(!sessions.contains(&"200.0".to_string()), "{lid}: {sessions:?}");
                assert_eq!(sessions.len(), 1, "{lid}: {sessions:?}");
            }
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}

/// Upstream #3116: a redelivered stanza is answered as before but reaches no
/// caller; the same id in another chat is another message. Its kept row
/// goes too.
#[tokio::test]
async fn a_redelivered_message_is_answered_but_not_upserted_again() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let (listener, config) = listener().await;
        let text = || proto::Message {
            conversation: Some("once".into()),
            ..Default::default()
        };
        let nodes = vec![
            stanza("DUP1", "200@s.whatsapp.net", text()),
            stanza("DUP1", "200@s.whatsapp.net", text()),
            stanza("DUP1", "300@s.whatsapp.net", text()),
            // One sender, one id, two chats.
            stanza("DUPG", "1@g.us", text()).attr("participant", "200@s.whatsapp.net"),
            stanza("DUPG", "2@g.us", text()).attr("participant", "200@s.whatsapp.net"),
            stanza("DUP2", "200@s.whatsapp.net", text()),
        ];
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.send_many(&nodes).await;
            let mut answered = vec![];
            while answered.len() < 6 {
                let node = peer.read().await;
                if node.tag == "receipt" {
                    answered.push(node.attrs["id"].clone());
                }
            }
            assert_eq!(answered, ["DUP1", "DUP1", "DUP1", "DUPG", "DUPG", "DUP2"]);
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut received = vec![];
        while let Ok(upsert) = timeout(Duration::from_millis(1500), upsert(&mut events)).await {
            let key = upsert.messages[0].key.clone().unwrap();
            received.push((key.id.unwrap(), key.remote_jid.unwrap()));
        }
        let ids: Vec<_> = received
            .iter()
            .map(|(id, chat)| format!("{id} {chat}"))
            .collect();
        assert_eq!(
            ids,
            [
                "DUP1 200@s.whatsapp.net",
                "DUP1 300@s.whatsapp.net",
                "DUPG 1@g.us",
                "DUPG 2@g.us",
                "DUP2 200@s.whatsapp.net",
            ]
        );
        drop(events);
        socket.close().await.unwrap();
        server.await.unwrap();
        let rows: i64 = rusqlite::Connection::open(auth.path().unwrap())
            .unwrap()
            .query_row("SELECT count(*) FROM inbox", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    })
    .await
    .unwrap();
}

/// Upstream #3414: messages still waiting for their turn when the connection
/// ends are left alone (not decrypted, not answered), for the server to send
/// again. After a logout nothing comes again: a socket made with
/// `Socket::new` reads them, one made with `Socket::connect` (upstream's
/// `autoConnect`) still leaves them, as the app may be deleting its state.
#[tokio::test]
async fn messages_waiting_at_a_close_are_left_to_the_server() {
    for (managed, logout) in [(false, false), (false, true), (true, true)] {
        timeout(Duration::from_secs(10), async {
            let temp = tempfile::tempdir().unwrap();
            let auth = store(&temp);
            let (listener, mut config) = listener().await;
            // The failing message holds the queue this long after its retry.
            config.retry_request_delay = Duration::from_millis(600);
            let failure = BinaryNode::new("message")
                .attr("id", "BROKEN")
                .attr("from", "200:1@s.whatsapp.net")
                .attr("t", "1700000000")
                .with_content(NodeContent::Children(vec![
                    BinaryNode::new("enc")
                        .attr("type", "msg")
                        .with_content(NodeContent::Bytes(vec![0])),
                ]));
            let waiting: Vec<_> = ["WAIT1", "WAIT2"]
                .into_iter()
                .map(|id| {
                    stanza(
                        id,
                        "300@s.whatsapp.net",
                        proto::Message {
                            conversation: Some("later".into()),
                            ..Default::default()
                        },
                    )
                })
                .collect();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                assert_eq!(peer.read().await.tag, "ib");
                peer.send(failure).await;
                loop {
                    let n = peer.read().await;
                    if n.tag == "iq" {
                        peer.result(&n).await;
                    } else if n.tag == "receipt" {
                        break;
                    }
                }
                for node in waiting {
                    peer.send(node).await;
                }
                if logout {
                    peer.send(
                        BinaryNode::new("stream:error").with_content(NodeContent::Children(vec![
                            BinaryNode::new("conflict").attr("type", "device_removed"),
                        ])),
                    )
                    .await;
                }
            });
            let (socket, mut events) = if managed {
                let (socket, events) = Socket::new(config, auth).unwrap();
                socket.open().await.unwrap();
                (socket, events)
            } else {
                Socket::connect(config, auth).await.unwrap()
            };
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            server.await.unwrap();
            let mut closed = None;
            let mut upserted = vec![];
            while let Ok(Ok(event)) = timeout(Duration::from_millis(1500), events.recv()).await {
                match event {
                    Event::Connection(baileys_rs::socket::ConnectionState::Closed {
                        code, ..
                    }) => closed = Some(code),
                    Event::MessagesUpserted(upsert) => {
                        upserted.push(upsert.messages[0].key.as_ref().unwrap().id.clone().unwrap())
                    }
                    _ => {}
                }
            }
            assert_eq!(closed, Some(if logout { 401 } else { 428 }));
            let read: Vec<_> = upserted
                .iter()
                .filter(|id| id.starts_with("WAIT"))
                .collect();
            if managed && logout {
                assert_eq!(read, ["WAIT1", "WAIT2"]);
            } else {
                assert!(read.is_empty(), "{managed} {logout}: {upserted:?}");
            }
        })
        .await
        .unwrap();
    }
}

/// Upstream #3577: on a reconnect, the end of the catch-up is reported once
/// the offline messages before it were handled, so it means "caught up".
#[tokio::test]
async fn a_reconnect_reports_the_catch_up_after_its_messages() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let mut creds = auth.load_credentials().unwrap();
        creds.account_sync_counter = 1;
        auth.save_credentials(&creds).unwrap();
        let (listener, mut config) = listener().await;
        config.retry_request_delay = Duration::from_millis(500);
        let failure = BinaryNode::new("message")
            .attr("id", "BROKEN")
            .attr("from", "200:1@s.whatsapp.net")
            .attr("t", "1700000000")
            .attr("offline", "1")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("enc")
                    .attr("type", "msg")
                    .with_content(NodeContent::Bytes(vec![0])),
            ]));
        let waited = stanza(
            "WAITED",
            "300@s.whatsapp.net",
            proto::Message {
                conversation: Some("while away".into()),
                ..Default::default()
            },
        )
        .attr("offline", "1");
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.send_many(&[
                failure,
                waited,
                BinaryNode::new("ib").with_content(NodeContent::Children(vec![
                    BinaryNode::new("offline").attr("count", "2"),
                ])),
            ])
            .await;
            loop {
                let n = peer.read().await;
                if n.tag == "iq" {
                    peer.result(&n).await;
                }
                if n.tag == "receipt" && n.attrs["id"] == "WAITED" {
                    break;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut order = vec![];
        while order.len() < 2 {
            match events.recv().await.unwrap() {
                Event::PendingNotifications => order.push("caught up".to_owned()),
                Event::MessagesUpserted(upsert)
                    if upsert
                        .messages
                        .iter()
                        .any(|m| m.key.as_ref().unwrap().id.as_deref() == Some("WAITED")) =>
                {
                    order.push("WAITED".to_owned());
                }
                _ => {}
            }
        }
        assert_eq!(order, ["WAITED", "caught up"]);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3647: a message from a number that names its LID moves
/// the number's sessions to the LID also when the pair is already stored
/// (before, a stored pair skipped the move, and a session left under the
/// number could no longer be used), and a stored pair that differs is
/// replaced after the move. #3547 on this side too: when the move fails for
/// a sender whose pair is stored, the message still goes through.
#[tokio::test]
async fn a_stored_pair_still_moves_the_sessions_of_its_number() {
    // (stored PN for the LID, the move fails)
    for (stored, broken) in [
        ("200@s.whatsapp.net", false),
        ("300@s.whatsapp.net", false),
        ("200@s.whatsapp.net", true),
    ] {
        timeout(Duration::from_secs(8), async {
            let temp = tempfile::tempdir().unwrap();
            let auth = store(&temp);
            let repository = direct::Repository::new(auth.clone());
            let mapping = repository.lid_mapping();
            mapping
                .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                    lid: "2000@lid".into(),
                    pn: stored.into(),
                }])
                .unwrap();
            let session: serde_json::Value = serde_json::from_str::<serde_json::Value>(
                include_str!("fixtures/migration.json"),
            )
            .unwrap()["cases"][0]["data"]["session"]["100.0"]
                .clone();
            if broken {
                rusqlite::Connection::open(auth.path().unwrap())
                    .unwrap()
                    .execute(
                        "INSERT INTO signal_keys (category,id,data) VALUES ('device-list','200',x'00')",
                        [],
                    )
                    .unwrap();
            } else {
                auth.set(&[
                    KeyMutation::put("200", KeyValue::DeviceList(vec!["0".into()])),
                    KeyMutation::put("200.0", KeyValue::Session(session)),
                ])
                .unwrap();
            }
            let (listener, config) = listener().await;
            let node = stanza(
                "KNOWN1",
                "200@s.whatsapp.net",
                proto::Message {
                    conversation: Some("hi".into()),
                    ..Default::default()
                },
            )
            .attr("sender_lid", "2000@lid");
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                peer.send(node).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let received = timeout(Duration::from_millis(1500), upsert(&mut events)).await;
            if broken {
                // The pair was stored, so the failed move doesn't end it.
                assert!(received.is_ok(), "known sender's message was refused");
            } else {
                assert!(received.is_ok(), "{stored}");
                let sessions = auth
                    .transaction(|tx| tx.key_ids(KeyCategory::Session))
                    .unwrap();
                assert!(!sessions.contains(&"200.0".to_string()), "{stored}: {sessions:?}");
                assert_eq!(sessions.len(), 1, "{stored}: {sessions:?}");
                // A fresh repository: this test's own one caches the pair it stored.
                let pn = direct::Repository::new(auth.clone())
                    .lid_mapping()
                    .get_pn_for_lid("2000@lid")
                    .unwrap()
                    .unwrap();
                assert!(pn.starts_with("200:") || pn.starts_with("200@"), "{stored}: {pn}");
            }
            socket.close().await.unwrap();
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}
