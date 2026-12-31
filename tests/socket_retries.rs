#[path = "support/socket_peer.rs"]
mod socket_peer;
// This shared fixture module also includes receipt-only helpers.
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
use baileys_rs::{
    auth::*,
    binary::{self, BinaryNode},
    crypto::{self, KeyPair},
    jid, messages, proto,
    signal::direct,
    socket::{Config, Socket},
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use support::{hex, node};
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
fn receiver() -> (direct::Repository, direct::Bundle) {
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
    (direct::Repository::new(store), bundle)
}
#[tokio::test]
async fn socket_retry_counts_limits_prekeys_recreation_and_fallback_phone_requests() {
    timeout(Duration::from_secs(12), async {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/retry_requests.json")).unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let temp = tempfile::tempdir().unwrap();
            let store = store(&temp);
            let mut creds = store.load_credentials().unwrap();
            let me = creds.me_id().unwrap().to_owned();
            let own = jid::Jid::parse(&me).unwrap().normalized();
            let routing = creds.routing_info.clone();
            creds.next_pre_key_id = 17;
            creds.first_unuploaded_pre_key_id = 1;
            store.save_credentials(&creds).unwrap();
            let mutations: Vec<_> = (1..=16)
                .map(|id| {
                    KeyMutation::put(id.to_string(), KeyValue::PreKey(creds.noise_key.clone()))
                })
                .collect();
            store.set(&mutations).unwrap();
            let (phone, bundle) = receiver();
            let sending = direct::Repository::new(store.clone());
            sending
                .lid_mapping()
                .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                    pn: own.clone(),
                    lid: "987654@lid".into(),
                }])
                .unwrap();
            sending.inject_session("987654@lid", &bundle).unwrap();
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
                enable_recent_message_cache: case["options"]["manager"].as_bool().unwrap(),
                max_msg_retry_count: 3,
                enable_auto_session_recreation: case["options"]["auto"].as_bool().unwrap(),
                query_timeout: Duration::from_secs(2),
                ..Default::default()
            };
            let server_case = case.clone();
            // Upstream 7.2.3 (#3142): only on the first retry, and not for every message.
            let fallback = !config.enable_recent_message_cache
                && !case["phone"].as_array().unwrap().is_empty();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                assert_eq!(peer.payload.device, Some(7));
                assert_eq!(peer.routing, routing);
                peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                    .await;
                assert!(peer.read().await.child("unified_session").is_some());
                if fallback {
                    let pdo = peer.read().await;
                    assert_eq!(pdo.attrs["category"], "peer");
                    assert_eq!(pdo.attrs["push_priority"], "high_force");
                    // Only an on-demand history request is privacy sensitive.
                    assert!(!pdo.attrs.contains_key("privacy_sensitive"));
                    assert_eq!(pdo.child("meta").unwrap().attrs["appdata"], "default");
                    let enc = pdo.child("enc").unwrap();
                    let kind = if enc.attrs["type"] == "pkmsg" {
                        direct::MessageType::PreKey
                    } else {
                        direct::MessageType::Signal
                    };
                    let Some(binary::NodeContent::Bytes(ciphertext)) = &enc.content else {
                        panic!("missing cipher bytes")
                    };
                    let bytes = phone.decrypt(&me, kind, ciphertext).unwrap();
                    let message = proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap();
                    assert!(message.device_sent_message.is_none());
                    let request = message
                        .protocol_message
                        .unwrap()
                        .peer_data_operation_request_message
                        .unwrap();
                    assert_eq!(
                        request.peer_data_operation_request_type,
                        Some(
                            proto::message::PeerDataOperationRequestType::PlaceholderMessageResend
                                as i32
                        )
                    );
                    assert_eq!(
                        request.placeholder_message_resend_request[0]
                            .message_key
                            .as_ref()
                            .unwrap()
                            .id
                            .as_deref(),
                        Some("RETRY")
                    );
                }
                // Upstream master #3397: a receipt with keys takes a new
                // pre-key, past every key generated so far (17, then 18),
                // where 7.3.1 reused the first unconfirmed one.
                let mut fresh = 17u32;
                for step in server_case["steps"].as_array().unwrap() {
                    if let Some(wire) = step["wire"].as_str() {
                        let mut sent = peer.read().await;
                        let mut expected = binary::decode(&hex(wire)).unwrap();
                        if expected.child("keys").is_some() {
                            let key = sent.child("keys").unwrap().child("key").unwrap();
                            assert_eq!(key.child_buffer("id"), Some(&fresh.to_be_bytes()[1..]));
                            fresh += 1;
                            for node in [&mut sent, &mut expected] {
                                let Some(binary::NodeContent::Children(children)) =
                                    &mut node.content
                                else {
                                    panic!("receipt without children")
                                };
                                let keys = children.iter_mut().find(|c| c.tag == "keys").unwrap();
                                let Some(binary::NodeContent::Children(parts)) = &mut keys.content
                                else {
                                    panic!("keys without children")
                                };
                                parts.retain(|part| part.tag != "key");
                            }
                        }
                        assert_eq!(
                            binary::encode(&sent).unwrap(),
                            binary::encode(&expected).unwrap()
                        );
                    }
                }
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            let incoming = node(&case["node"]);
            for (attempt, step) in case["steps"].as_array().unwrap().iter().enumerate() {
                socket
                    .send_retry_request(&incoming, attempt == 4)
                    .await
                    .unwrap();
                let c = store.load_credentials().unwrap();
                // Each receipt with keys (the 2nd and 3rd) took a new key.
                assert_eq!(step["first"], [1, 2, 3, 3, 3][attempt]);
                assert_eq!(c.next_pre_key_id, [17, 18, 19, 19, 19][attempt]);
                assert_eq!(c.first_unuploaded_pre_key_id, [1, 18, 19, 19, 19][attempt]);
            }
            if let Some(manager) = socket.message_retry_manager() {
                let stats = manager.statistics().unwrap();
                // Attempts 4 and 5 are past the limit of 3.
                assert_eq!(stats.total_retries, 3);
                assert_eq!(stats.failed_retries, 2);
                assert_eq!(
                    stats.session_recreations,
                    if case["options"]["auto"] == true {
                        2
                    } else {
                        0
                    }
                );
                manager.cancel_pending_phone_request("RETRY").unwrap();
            }
            let mut updates = 0;
            while let Ok(event) = events.try_recv() {
                if matches!(event, baileys_rs::socket::Event::CredentialsUpdated) {
                    updates += 1;
                }
            }
            // The two receipts with keys each save a new pre-key. The login
            // saves nothing: its LID is the paired one (upstream master
            // #3595, 7002ec6a).
            assert!(updates >= 2, "{updates}");
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn scheduled_resend_and_resolved_placeholder_and_failed_key_preparation() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let mut creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let own = jid::Jid::parse(&me).unwrap().normalized();
        let routing = creds.routing_info.clone();
        creds.next_pre_key_id = 2;
        creds.first_unuploaded_pre_key_id = 1;
        store.save_credentials(&creds).unwrap();
        let (phone, bundle) = receiver();
        let (remote, remote_bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: own.clone(),
                lid: "987654@lid".into(),
            }])
            .unwrap();
        sending.inject_session("987654@lid", &bundle).unwrap();
        sending
            .inject_session("200:1@s.whatsapp.net", &remote_bundle)
            .unwrap();
        drop(remote);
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
        let (delivered_tx, delivered_rx) = tokio::sync::oneshot::channel();
        let (fresh_tx, fresh_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.payload.device, Some(7));
            assert_eq!(peer.routing, routing);
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            // Upstream master #3397: the receipt takes a new key, so the
            // unconfirmed key 1, which the store can't read, is never read.
            let bad = peer.read().await;
            assert_eq!(bad.attrs["id"], "BAD");
            let bad = baileys_rs::signal::wire::extract_retry_bundle(&bad).unwrap();
            assert_eq!(bad.pre_key.as_ref().unwrap().id, 2);
            let probe = peer.read().await;
            assert!(probe.child("probe").is_some());
            peer.result(&probe).await;
            let first = peer.read().await;
            assert_eq!(first.attrs["type"], "retry");
            assert_eq!(first.child("retry").unwrap().attrs["count"], "1");
            assert!(first.child("keys").is_none());
            let second = peer.read().await;
            assert_eq!(second.child("retry").unwrap().attrs["count"], "2");
            assert!(second.child("keys").is_some());
            let pdo = peer.read().await;
            assert_eq!(pdo.attrs["category"], "peer");
            let enc = pdo.child("enc").unwrap();
            let Some(binary::NodeContent::Bytes(ciphertext)) = &enc.content else {
                panic!()
            };
            let bytes = phone
                .decrypt(&me, direct::MessageType::PreKey, ciphertext)
                .unwrap();
            let payload = proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap();
            assert!(payload.device_sent_message.is_none());
            let request = payload
                .protocol_message
                .unwrap()
                .peer_data_operation_request_message
                .unwrap();
            // The phone is told the user, not the device (upstream 7.2.2, #3113).
            assert_eq!(
                request.placeholder_message_resend_request[0].message_key,
                Some(proto::MessageKey {
                    remote_jid: Some("200@s.whatsapp.net".into()),
                    from_me: Some(false),
                    id: Some("SCHEDULED".into()),
                    participant: None,
                })
            );
            delivered_tx.send(()).unwrap();
            let fresh = peer.read().await;
            assert_eq!(fresh.attrs["id"], "FRESH");
            let bundle = baileys_rs::signal::wire::extract_retry_bundle(&fresh).unwrap();
            assert_eq!(bundle.pre_key.as_ref().unwrap().id, 4);
            phone.inject_session(&me, &bundle).unwrap();
            fresh_tx
                .send(phone.encrypt(&me, b"generated retry key").unwrap())
                .unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut incoming = BinaryNode::new("message")
            .attr("from", "200:1@s.whatsapp.net")
            .attr("id", "WAIT")
            // Recent against the real clock: the phone isn't asked for messages
            // over 14 days old (upstream 7.2.3, #3142).
            .attr("t", "4000000000")
            .attr("sender_lid", "800@lid");
        let mut data =
            messages::decode_node(&incoming, creds.me_id().unwrap(), "987654:7@lid").unwrap();
        data.message.push_name = Some("Original metadata".into());
        let key = data.message.key.clone().unwrap();
        let worker = socket.clone();
        let worker_key = key.clone();
        let preserved = data.clone();
        let request = tokio::spawn(async move {
            worker
                .request_placeholder_resend(&worker_key, Some(preserved))
                .await
                .unwrap()
        });
        timeout(Duration::from_secs(2), async {
            while !socket.has_pending_placeholder_resend("WAIT").await.unwrap() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            socket
                .request_placeholder_resend(&key, None)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            socket.resolve_placeholder_resend("WAIT").await.unwrap(),
            Some(data)
        );
        assert_eq!(request.await.unwrap().as_deref(), Some("RESOLVED"));
        incoming.attrs.insert("id".into(), "BAD".into());
        // An unconfirmed pre-key row the store can't read is left alone: the
        // receipt takes a new key (upstream master #3397). Before, it failed
        // the key preparation.
        let database = rusqlite::Connection::open(store.path().unwrap()).unwrap();
        database
            .execute(
                "INSERT INTO signal_keys (category,id,data) VALUES ('pre-key','1',x'00')",
                [],
            )
            .unwrap();
        socket.send_retry_request(&incoming, true).await.unwrap();
        socket
            .message_retry_manager()
            .unwrap()
            .cancel_pending_phone_request("BAD")
            .unwrap();
        let credentials = store.load_credentials().unwrap();
        assert_eq!(
            (
                credentials.first_unuploaded_pre_key_id,
                credentials.next_pre_key_id
            ),
            (3, 3)
        );
        assert!(store.get(KeyCategory::PreKey, &["1".into()]).is_err());
        socket
            .query(
                BinaryNode::new("iq").attr("type", "get").with_content(
                    binary::NodeContent::Children(vec![BinaryNode::new("probe")]),
                ),
                None,
            )
            .await
            .unwrap();
        store
            .set(&[KeyMutation::put(
                "1",
                KeyValue::PreKey(creds.noise_key.clone()),
            )])
            .unwrap();
        incoming.attrs.insert("id".into(), "SCHEDULED".into());
        socket.send_retry_request(&incoming, false).await.unwrap();
        assert!(sending.validate_session("200:1@s.whatsapp.net").unwrap());
        socket.send_retry_request(&incoming, false).await.unwrap();
        assert!(!sending.validate_session("200:1@s.whatsapp.net").unwrap());
        assert_eq!(
            store
                .load_credentials()
                .unwrap()
                .first_unuploaded_pre_key_id,
            4
        );
        timeout(Duration::from_secs(7), delivered_rx)
            .await
            .unwrap()
            .unwrap();
        let stats = socket
            .message_retry_manager()
            .unwrap()
            .statistics()
            .unwrap();
        assert_eq!(stats.phone_requests, 1);
        assert_eq!(stats.session_recreations, 1);
        incoming.attrs.insert("id".into(), "FRESH".into());
        socket.send_retry_request(&incoming, true).await.unwrap();
        socket
            .message_retry_manager()
            .unwrap()
            .cancel_pending_phone_request("FRESH")
            .unwrap();
        let credentials = store.load_credentials().unwrap();
        assert_eq!(credentials.first_unuploaded_pre_key_id, 5);
        assert_eq!(credentials.next_pre_key_id, 5);
        assert!(
            store
                .get(KeyCategory::PreKey, &["4".into()])
                .unwrap()
                .contains_key("4")
        );
        let reply = fresh_rx.await.unwrap();
        assert_eq!(
            sending
                .decrypt("987654@lid", reply.kind, &reply.ciphertext)
                .unwrap(),
            b"generated retry key"
        );
        assert!(
            store
                .get(KeyCategory::PreKey, &["4".into()])
                .unwrap()
                .is_empty()
        );
        assert!(
            socket
                .has_pending_placeholder_resend("SCHEDULED")
                .await
                .unwrap()
        );
        socket.close().await.unwrap();
        assert!(
            !socket
                .has_pending_placeholder_resend("SCHEDULED")
                .await
                .unwrap()
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.3 (#3142): a message that arrives while its placeholder request
/// waits cancels the request; one of our own `peer` messages doesn't.
#[tokio::test]
async fn an_arriving_message_cancels_its_pending_placeholder_request() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let own = jid::Jid::parse(&me).unwrap().normalized();
        let (_phone, bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: own.clone(),
                lid: "987654@lid".into(),
            }])
            .unwrap();
        sending.inject_session("987654@lid", &bundle).unwrap();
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
        let plaintext = |id: &str, from: &str| {
            BinaryNode::new("message")
                .attr("id", id)
                .attr("from", from)
                .attr("t", "4000000000")
                .with_content(binary::NodeContent::Children(vec![
                    BinaryNode::new("plaintext").with_content(binary::NodeContent::Bytes(
                        proto::Message {
                            conversation: Some("here".into()),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    )),
                ]))
        };
        let own_device = jid::encode(
            &jid::Jid::parse(&me).unwrap().user,
            "s.whatsapp.net",
            Some(3),
            None,
        );
        let (peer_tx, peer_rx) = tokio::sync::oneshot::channel::<()>();
        let (late_tx, late_rx) = tokio::sync::oneshot::channel::<()>();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer_rx.await.unwrap();
            peer.send(plaintext("PEER", &own_device).attr("category", "peer"))
                .await;
            let receipt = peer.read().await;
            assert_eq!(receipt.attrs["type"], "peer_msg");
            // Our own peer message leaves the request alone: the phone is asked.
            let pdo = peer.read().await;
            assert_eq!(pdo.attrs["category"], "peer");
            assert!(pdo.child("enc").is_some());
            late_rx.await.unwrap();
            peer.send(plaintext("LATE", "200@s.whatsapp.net")).await;
            let receipt = peer.read().await;
            assert_eq!(receipt.tag, "receipt");
            assert_eq!(receipt.attrs["id"], "LATE");
            // The contact's message cancels it: nothing more is sent.
            assert!(timeout(Duration::from_secs(3), peer.read()).await.is_err());
            done_tx.send(()).unwrap();
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let key = |id: &str| proto::MessageKey {
            remote_jid: Some("200@s.whatsapp.net".into()),
            from_me: Some(false),
            id: Some(id.into()),
            participant: None,
        };
        let request = {
            let socket = socket.clone();
            let key = key("PEER");
            tokio::spawn(async move { socket.request_placeholder_resend(&key, None).await })
        };
        tokio::task::yield_now().await;
        peer_tx.send(()).unwrap();
        let sent = request.await.unwrap().unwrap();
        assert!(sent.is_some_and(|id| id != "RESOLVED"));
        let request = {
            let socket = socket.clone();
            let key = key("LATE");
            tokio::spawn(async move { socket.request_placeholder_resend(&key, None).await })
        };
        while !socket.has_pending_placeholder_resend("LATE").await.unwrap() {
            tokio::task::yield_now().await;
        }
        late_tx.send(()).unwrap();
        assert_eq!(request.await.unwrap().unwrap().as_deref(), Some("RESOLVED"));
        // The cancelled request's cache entry goes too.
        timeout(Duration::from_secs(1), async {
            while socket.has_pending_placeholder_resend("LATE").await.unwrap() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        done_rx.await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.3 (#3142): a cache the caller passed in can outlive the socket, so
/// closing it cancels pending placeholder requests and clears their entries.
#[tokio::test]
async fn closing_the_socket_clears_pending_requests_from_a_callers_cache() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cache = baileys_rs::cache::Cache::new(baileys_rs::cache::MemoryStore::new(
            Duration::from_secs(3600),
        ));
        let config = Config {
            fire_init_queries: false,
            announce_presence_on_connect: false,
            url: format!("ws://{}", listener.local_addr().unwrap()),
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            initialize_session: false,
            placeholder_resend_cache: Some(cache.clone()),
            ..Default::default()
        };
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let request = {
            let socket = socket.clone();
            let key = proto::MessageKey {
                remote_jid: Some("200@s.whatsapp.net".into()),
                from_me: Some(false),
                id: Some("OPEN".into()),
                participant: None,
            };
            tokio::spawn(async move { socket.request_placeholder_resend(&key, None).await })
        };
        while cache.get("OPEN").await.is_none() {
            tokio::task::yield_now().await;
        }
        socket.close().await.unwrap();
        server.await.unwrap();
        timeout(Duration::from_secs(1), async {
            while cache.get("OPEN").await.is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(request.await.unwrap().unwrap().as_deref(), Some("RESOLVED"));
    })
    .await
    .unwrap();
}
/// Upstream 7.3.0 (aa87fba6, 6d0b4a92): an on-demand history request reaches
/// the phone unwrapped and marked `privacy_sensitive="1"`.
#[tokio::test]
async fn an_on_demand_history_request_is_privacy_sensitive_and_unwrapped() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let own = jid::Jid::parse(&me).unwrap().normalized();
        let (phone, bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: own.clone(),
                lid: "987654@lid".into(),
            }])
            .unwrap();
        sending.inject_session("987654@lid", &bundle).unwrap();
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
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let pdo = peer.read().await;
            assert_eq!(pdo.attrs["to"], own.to_string());
            assert_eq!(pdo.attrs["category"], "peer");
            assert_eq!(pdo.attrs["push_priority"], "high_force");
            assert_eq!(pdo.attrs["privacy_sensitive"], "1");
            let enc = pdo.child("enc").unwrap();
            let kind = if enc.attrs["type"] == "pkmsg" {
                direct::MessageType::PreKey
            } else {
                direct::MessageType::Signal
            };
            let Some(binary::NodeContent::Bytes(ciphertext)) = &enc.content else {
                panic!("missing cipher bytes")
            };
            let bytes = phone.decrypt(&me, kind, ciphertext).unwrap();
            let payload = proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap();
            assert!(payload.device_sent_message.is_none(), "{payload:?}");
            let request = payload
                .protocol_message
                .unwrap()
                .peer_data_operation_request_message
                .unwrap();
            assert_eq!(
                request.peer_data_operation_request_type,
                Some(proto::message::PeerDataOperationRequestType::HistorySyncOnDemand as i32)
            );
            let history = request.history_sync_on_demand_request.unwrap();
            assert_eq!(history.oldest_msg_id.as_deref(), Some("OLDEST"));
            assert_eq!(history.on_demand_msg_count, Some(50));
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let oldest = proto::MessageKey {
            remote_jid: Some("200@s.whatsapp.net".into()),
            from_me: Some(false),
            id: Some("OLDEST".into()),
            ..Default::default()
        };
        socket
            .fetch_message_history(50, &oldest, 1_700_000_000)
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

fn seeded_config(listener: &TcpListener) -> Config {
    Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        initialize_session: false,
        enable_recent_message_cache: false,
        query_timeout: Duration::from_secs(2),
        ..Default::default()
    }
}

fn counted_message(id: &str, t: &str, count: &str) -> BinaryNode {
    BinaryNode::new("message")
        .attr("from", "200:1@s.whatsapp.net")
        .attr("id", id)
        .attr("t", t)
        .with_content(binary::NodeContent::Children(vec![
            BinaryNode::new("enc")
                .attr("type", "msg")
                .attr("v", "2")
                .attr("count", count)
                .with_content(binary::NodeContent::Bytes(vec![1])),
        ]))
}

/// Upstream master #3301: without a count of its own, a retry continues from the message's
/// `<enc count>`, and a first copy already past the limit asks the phone.
#[tokio::test]
async fn a_retry_continues_from_the_messages_own_count() {
    timeout(Duration::from_secs(15), async {
        {
            let temp = tempfile::tempdir().unwrap();
            let store = store(&temp);
            let creds = store.load_credentials().unwrap();
            let me = creds.me_id().unwrap().to_owned();
            let own = jid::Jid::parse(&me).unwrap().normalized();
            let (phone, bundle) = receiver();
            let sending = direct::Repository::new(store.clone());
            sending
                .lid_mapping()
                .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                    pn: own.clone(),
                    lid: "987654@lid".into(),
                }])
                .unwrap();
            sending.inject_session("987654@lid", &bundle).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let config = seeded_config(&listener);
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                    .await;
                assert!(peer.read().await.child("unified_session").is_some());
                // An old message: the phone isn't asked for it.
                let receipt = peer.read().await;
                assert_eq!(receipt.attrs["id"], "SEED");
                let count = &receipt.child("retry").unwrap().attrs["count"];
                assert_eq!(count, "3");
                assert!(receipt.child("keys").is_some());
                {
                    // Past the limit at once: no receipt, but the phone is
                    // asked, as this socket never asked it before.
                    let pdo = peer.read().await;
                    assert_eq!(pdo.attrs["category"], "peer");
                    let enc = pdo.child("enc").unwrap();
                    let Some(binary::NodeContent::Bytes(ciphertext)) = &enc.content else {
                        panic!()
                    };
                    let bytes = phone
                        .decrypt(&me, direct::MessageType::PreKey, ciphertext)
                        .unwrap();
                    let payload = proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap();
                    let request = payload
                        .protocol_message
                        .unwrap()
                        .peer_data_operation_request_message
                        .unwrap();
                    assert_eq!(
                        request.placeholder_message_resend_request[0]
                            .message_key
                            .as_ref()
                            .unwrap()
                            .id
                            .as_deref(),
                        Some("CAP")
                    );
                }
                let probe = peer.read().await;
                assert!(probe.child("probe").is_some());
                peer.result(&probe).await;
                peer.closed().await;
            });
            let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
            socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
            socket
                .send_retry_request(&counted_message("SEED", "1700000000", "2"), false)
                .await
                .unwrap();
            socket
                .send_retry_request(&counted_message("CAP", "4000000000", "5"), false)
                .await
                .unwrap();
            socket
                .query(
                    BinaryNode::new("iq").attr("type", "get").with_content(
                        binary::NodeContent::Children(vec![BinaryNode::new("probe")]),
                    ),
                    None,
                )
                .await
                .unwrap();
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// Upstream master #3664 (c): without a retry manager, a phone request that
/// fails (here the server refuses our phone's keys) is logged, and the retry
/// receipt still goes out.
#[tokio::test]
async fn a_failed_phone_request_does_not_hold_back_the_retry_receipt() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = seeded_config(&listener);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let mut refused = 0;
            let receipt = loop {
                let node = peer.read().await;
                match node.tag.as_str() {
                    "iq" => {
                        // No keys for our phone: the request can't be sent.
                        refused += 1;
                        peer.send(
                            BinaryNode::new("iq")
                                .attr("id", node.attrs["id"].clone())
                                .attr("type", "error")
                                .with_content(binary::NodeContent::Children(vec![
                                    BinaryNode::new("error")
                                        .attr("code", "500")
                                        .attr("text", "internal-server-error"),
                                ])),
                        )
                        .await;
                    }
                    "receipt" => break node,
                    other => panic!("unexpected {other}: {node:?}"),
                }
            };
            assert!(refused > 0, "the phone was never asked");
            assert_eq!(receipt.attrs["id"], "FAIL");
            assert_eq!(receipt.attrs["type"], "retry");
            assert_eq!(receipt.child("retry").unwrap().attrs["count"], "1");
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .send_retry_request(&counted_message("FAIL", "4000000000", "0"), false)
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3549: without a connection nothing is encrypted for the
/// phone, and the request is dropped instead of left waiting for an answer.
#[tokio::test]
async fn a_placeholder_request_without_a_connection_is_dropped() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = seeded_config(&listener);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.closed().await;
        });
        // Our phone's session, which a request encrypted for it would move on.
        let (_phone, bundle) = receiver();
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
        let sending = direct::Repository::new(store.clone());
        sending
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: jid::Jid::parse(&me).unwrap().normalized(),
                lid: "987654@lid".into(),
            }])
            .unwrap();
        sending.inject_session("987654@lid", &bundle).unwrap();
        let sessions = || {
            let database = rusqlite::Connection::open(store.path().unwrap()).unwrap();
            let mut rows = database
                .prepare("SELECT id, data FROM signal_keys WHERE category = 'session' ORDER BY id")
                .unwrap();
            rows.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
        };
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
        let before = sessions();
        assert!(!before.is_empty());
        let key = proto::MessageKey {
            remote_jid: Some("200@s.whatsapp.net".into()),
            from_me: Some(false),
            id: Some("CLOSED".into()),
            participant: None,
        };
        assert!(matches!(
            socket.request_placeholder_resend(&key, None).await,
            Err(baileys_rs::socket::Error::Closed(_))
        ));
        assert!(
            !socket
                .has_pending_placeholder_resend("CLOSED")
                .await
                .unwrap()
        );
        assert_eq!(sessions(), before);
    })
    .await
    .unwrap();
}

/// Upstream master #3384: a retry receipt is for the connection its message
/// came on, and a pre-key that can't be saved leaves the receipt without keys.
#[tokio::test]
async fn a_retry_receipt_stays_on_its_connection_and_goes_without_a_key_it_cant_save() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = seeded_config(&listener);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            // Nothing for the ended connection: the next is the keyless one.
            let receipt = peer.read().await;
            assert_eq!(receipt.attrs["id"], "NOKEY");
            assert_eq!(receipt.attrs["type"], "retry");
            assert!(receipt.child("keys").is_none());
            let probe = peer.read().await;
            assert!(probe.child("probe").is_some());
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let before = serde_json::to_value(store.load_credentials().unwrap()).unwrap();
        let stale = socket.connection_number() + 1;
        assert!(matches!(
            socket
                .send_retry_request_on(&counted_message("STALE", "1700000000", "1"), true, stale)
                .await,
            Err(baileys_rs::socket::Error::Closed(_))
        ));
        assert_eq!(
            serde_json::to_value(store.load_credentials().unwrap()).unwrap(),
            before
        );
        let database = rusqlite::Connection::open(store.path().unwrap()).unwrap();
        database
            .execute_batch(
                "CREATE TRIGGER no_prekeys BEFORE INSERT ON signal_keys \
                 WHEN NEW.category = 'pre-key' BEGIN SELECT RAISE(ABORT, 'full'); END;",
            )
            .unwrap();
        socket
            .send_retry_request(&counted_message("NOKEY", "1700000000", "1"), true)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(store.load_credentials().unwrap()).unwrap(),
            before
        );
        socket
            .query(
                BinaryNode::new("iq").attr("type", "get").with_content(
                    binary::NodeContent::Children(vec![BinaryNode::new("probe")]),
                ),
                None,
            )
            .await
            .unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
        // A closed socket reports that it is closed.
        assert!(matches!(
            socket
                .send_retry_request(&counted_message("LATE", "1700000000", "1"), false)
                .await,
            Err(baileys_rs::socket::Error::Closed(_))
        ));
    })
    .await
    .unwrap();
}

/// Upstream master #3286: `fetch_recent_conversations` asks the phone for its
/// recent chats with a peer request of its own type; both counts must be above 0.
#[tokio::test]
async fn recent_conversations_are_asked_of_the_phone() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let own = jid::Jid::parse(&me).unwrap().normalized();
        let (phone, bundle) = receiver();
        let sending = direct::Repository::new(store.clone());
        sending
            .lid_mapping()
            .store_mappings(&[baileys_rs::signal::mapping::Mapping {
                pn: own.clone(),
                lid: "987654@lid".into(),
            }])
            .unwrap();
        sending.inject_session("987654@lid", &bundle).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = seeded_config(&listener);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let pdo = peer.read().await;
            assert_eq!(pdo.attrs["category"], "peer");
            let enc = pdo.child("enc").unwrap();
            let kind = if enc.attrs["type"] == "pkmsg" {
                direct::MessageType::PreKey
            } else {
                direct::MessageType::Signal
            };
            let Some(binary::NodeContent::Bytes(ciphertext)) = &enc.content else {
                panic!("missing cipher bytes")
            };
            let bytes = phone.decrypt(&me, kind, ciphertext).unwrap();
            let payload = proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap();
            let request = payload
                .protocol_message
                .unwrap()
                .peer_data_operation_request_message
                .unwrap();
            assert_eq!(
                request.peer_data_operation_request_type,
                Some(
                    proto::message::PeerDataOperationRequestType::RecentConversationsOnDemandRequest
                        as i32
                )
            );
            let recent = request.recent_conversations_on_demand_request.unwrap();
            assert_eq!(recent.conversation_count, Some(10));
            assert_eq!(recent.messages_per_conversation, Some(5));
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        assert!(matches!(
            socket.fetch_recent_conversations(0, 5).await,
            Err(baileys_rs::socket::Error::Config)
        ));
        assert!(matches!(
            socket.fetch_recent_conversations(10, 0).await,
            Err(baileys_rs::socket::Error::Config)
        ));
        socket.fetch_recent_conversations(10, 5).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
