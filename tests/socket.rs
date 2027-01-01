#[path = "support/group_metadata_74.rs"]
mod group_metadata_74;
#[path = "support/group_operations.rs"]
mod group_operations;
#[path = "support/json_numbers.rs"]
mod json_numbers;
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::{Contact, Credentials, SqliteAuthStore},
    binary::{self, BinaryNode, NodeContent},
    crypto::KeyPair,
    socket::{Config, ConnectionState, Error, Event, Socket},
};
use socket_peer::{Peer, ROOT_PRIVATE};
use tokio::{
    net::TcpListener,
    sync::broadcast,
    time::{Duration, timeout},
};

fn credentials() -> Credentials {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    serde_json::from_value(fixture["empty"].clone()).unwrap()
}
fn hex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn store(temp: &tempfile::TempDir, registered: bool) -> SqliteAuthStore {
    let store = SqliteAuthStore::open(temp.path()).unwrap();
    let mut creds = credentials();
    if registered {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
        let node = binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap();
        baileys_rs::connection::configure_successful_pairing(&node, &creds)
            .unwrap()
            .apply(&mut creds);
    }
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
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(2),
        initialize_session: false,
        ..Default::default()
    };
    (listener, config)
}
async fn event(
    events: &mut broadcast::Receiver<Event>,
    predicate: impl Fn(&Event) -> bool,
) -> Event {
    timeout(Duration::from_secs(3), async {
        loop {
            let event = events.recv().await.unwrap();
            if predicate(&event) {
                return event;
            }
        }
    })
    .await
    .unwrap()
}
fn query(id: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("type", "get")
        .attr("id", id)
        .attr("xmlns", "test")
}

#[tokio::test]
async fn encrypted_incoming_message_decrypts_on_blocking_executor() {
    use baileys_rs::auth::{KeyCategory, KeyMutation, KeyStore, KeyValue};
    use baileys_rs::{messages, proto, signal::direct};
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let recipient = store(&temp, true);
        recipient
            .set(&[KeyMutation::put(
                "200",
                KeyValue::DeviceList(vec!["1".into()]),
            )])
            .unwrap();
        let creds = recipient.load_credentials().unwrap();
        let sender_store = SqliteAuthStore::in_memory().unwrap();
        sender_store
            .save_credentials(&Credentials::generate().unwrap())
            .unwrap();
        let sender = direct::Repository::new(sender_store);
        sender
            .inject_session(
                creds.me_id().unwrap(),
                &direct::Bundle {
                    registration_id: creds.registration_id.into(),
                    identity: baileys_rs::crypto::signal_public_key(
                        &creds.signed_identity_key.public,
                    )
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
        let content = proto::Message {
            conversation: Some("native message over Noise".into()),
            ..Default::default()
        };
        let encrypted = sender
            .encrypt(creds.me_id().unwrap(), &messages::encode(&content).unwrap())
            .unwrap();
        let stanza = BinaryNode::new("message")
            .attr("id", "MSG1")
            .attr("from", "200:1@s.whatsapp.net")
            .attr("t", "1700000000")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("enc")
                    .attr("type", "pkmsg")
                    .with_content(NodeContent::Bytes(encrypted.ciphertext)),
            ]));
        let second_content = proto::Message {
            conversation: Some("message after envelope migration".into()),
            ..Default::default()
        };
        let second_encrypted = sender
            .encrypt(
                creds.me_id().unwrap(),
                &messages::encode(&second_content).unwrap(),
            )
            .unwrap();
        let second_stanza = BinaryNode::new("message")
            .attr("id", "MSG2")
            .attr("from", "200:1@s.whatsapp.net")
            .attr("t", "1700000001")
            .attr("sender_lid", "900@lid")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("enc")
                    .attr("type", "pkmsg")
                    .with_content(NodeContent::Bytes(second_encrypted.ciphertext)),
            ]));
        let (listener, mut config) = listener().await;
        config.process_messages = false;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send(stanza).await;
            peer.send(second_stanza).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, recipient.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let Event::Node(node) = event(
            &mut events,
            |e| matches!(e, Event::Node(n) if n.tag == "message"),
        )
        .await
        else {
            unreachable!()
        };
        let decrypted = socket.decrypt_message(node).await.unwrap();
        assert!(decrypted.envelope.message.message_stub_type.is_none());
        assert_eq!(decrypted.envelope.message.message, Some(content));
        assert!(
            recipient
                .get(KeyCategory::Session, &["200.1".into()])
                .unwrap()
                .contains_key("200.1")
        );
        let Event::Node(node) = event(
            &mut events,
            |e| matches!(e, Event::Node(n) if n.tag == "message"),
        )
        .await
        else {
            unreachable!()
        };
        let decrypted = socket.decrypt_message(node).await.unwrap();
        assert!(decrypted.mapping_errors.is_empty());
        assert!(decrypted.envelope.message.message_stub_type.is_none());
        assert_eq!(decrypted.envelope.message.message, Some(second_content));
        assert!(
            recipient
                .get(KeyCategory::Session, &["200.1".into()])
                .unwrap()
                .is_empty()
        );
        assert!(
            recipient
                .get(KeyCategory::Session, &["900_1.1".into()])
                .unwrap()
                .contains_key("900_1.1")
        );
        assert!(
            direct::Repository::new(recipient)
                .validate_session("200:1@s.whatsapp.net")
                .unwrap()
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn own_session_migration_failure_keeps_logged_in_socket_open() {
    use baileys_rs::auth::{KeyCategory, KeyMutation, KeyStore, KeyValue};
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let record = serde_json::json!({"version":"invalid"});
        store.set(&[KeyMutation::put("123456789.7", KeyValue::Session(record.clone()))]).unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let request = peer.read().await;
            peer.result(&request).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket.query(query("after-migration-failure"), None).await.unwrap();
        assert!(matches!(store.get(KeyCategory::Session, &["123456789.7".into()]).unwrap().get("123456789.7"), Some(KeyValue::Session(value)) if value == &record));
        assert!(store.get(KeyCategory::Session, &["987654_1.7".into()]).unwrap().is_empty());
        assert_eq!(baileys_rs::signal::mapping::Store::new(store).get_lid_for_pn("123456789:7@s.whatsapp.net").unwrap().as_deref(), Some("987654:7@lid"));
        socket.close().await.unwrap();
        server.await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn device_discovery_cache_and_session_assertions_use_lid_addresses() {
    use baileys_rs::auth::{KeyCategory, KeyStore, KeyValue};
    fn device_response(request: &BinaryNode, user: &str, lid: Option<&str>) -> BinaryNode {
        let mut protocols = vec![
            BinaryNode::new("devices").with_content(NodeContent::Children(vec![
                BinaryNode::new("device-list").with_content(NodeContent::Children(vec![
                    BinaryNode::new("device").attr("id", "0"),
                    BinaryNode::new("device")
                        .attr("id", "1")
                        .attr("key-index", "9"),
                ])),
            ])),
        ];
        if let Some(lid) = lid {
            protocols.push(BinaryNode::new("lid").attr("val", lid));
        }
        BinaryNode::new("iq")
            .attr("id", &request.attrs["id"])
            .attr("type", "result")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                    BinaryNode::new("list").with_content(NodeContent::Children(vec![
                        BinaryNode::new("user")
                            .attr("jid", user)
                            .with_content(NodeContent::Children(protocols)),
                    ])),
                ])),
            ]))
    }
    fn bundle_response(request: &BinaryNode, template: &BinaryNode, jid: &str) -> BinaryNode {
        let mut reply = template.clone();
        reply.attrs.insert("id".into(), request.attrs["id"].clone());
        let Some(NodeContent::Children(list)) = &mut reply.content else {
            unreachable!()
        };
        let Some(NodeContent::Children(users)) = &mut list[0].content else {
            unreachable!()
        };
        users[0].attrs.insert("jid".into(), jid.into());
        reply
    }
    fn assert_key(request: &BinaryNode, jid: &str, force: bool) {
        let users = request.child("key").unwrap().all_children();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].attrs["jid"], jid);
        assert_eq!(
            users[0].attrs.get("reason").map(String::as_str),
            force.then_some("identity")
        );
    }
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let fixture: serde_json::Value = serde_json::from_str(include_str!("fixtures/usync.json")).unwrap();
        let template = binary::decode(&hex(fixture["signal"]["bundles"].as_str().unwrap())).unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let request = peer.read().await;
            assert_eq!(request.child("usync").unwrap().attrs["context"], "message");
            assert_eq!(request.child("usync").unwrap().child("list").unwrap().all_children()[0].attrs["jid"], "200@s.whatsapp.net");
            peer.send(device_response(&request, "200@s.whatsapp.net", Some("800@lid"))).await;
            let request = peer.read().await;
            assert_key(&request, "800@lid", true);
            peer.send(bundle_response(&request, &template, "800@lid")).await;
            let request = peer.read().await;
            assert_key(&request, "800:1@lid", false);
            peer.send(bundle_response(&request, &template, "800:1@lid")).await;
            let request = peer.read().await;
            assert_key(&request, "800:1@lid", true);
            peer.send(bundle_response(&request, &template, "800:1@lid")).await;
            let request = peer.read().await;
            assert_eq!(request.child("usync").unwrap().attrs["context"], "message");
            // Upstream 7.2.1 (#3067): 800@lid is already mapped to 200 and has a
            // session, so this lookup forces no new one (7.0.2 forced it again).
            peer.send(device_response(&request, "200@s.whatsapp.net", Some("800@lid"))).await;
            let request = peer.read().await;
            assert_eq!(request.child("usync").unwrap().attrs["context"], "background");
            peer.send(device_response(&request, "300@s.whatsapp.net", Some("700@lid"))).await;
            let request = peer.read().await;
            assert_key(&request, "700:1@lid", true);
            peer.send(bundle_response(&request, &template, "700:1@lid")).await;
            let request = peer.read().await;
            let users = request.child("key").unwrap().all_children();
            assert_eq!(users.iter().map(|u| u.attrs["jid"].as_str()).collect::<Vec<_>>(), ["700:1@lid", "800@lid"]);
            assert!(users.iter().all(|u| u.attrs.get("reason").is_some_and(|s| s == "identity")));
            peer.send(bundle_response(&request, &template, "700:1@lid")).await;
            let request = peer.read().await;
            assert_eq!(request.child("usync").unwrap().attrs["context"], "background");
            peer.send(device_response(&request, "400@s.whatsapp.net", None)).await;
            // Upstream master #3285 (early 7.4.0 E8): a PN with no LID is
            // asked for by the PN, not left out.
            let request = peer.read().await;
            let users = request.child("key").unwrap().all_children();
            assert_eq!(users.iter().map(|u| u.attrs["jid"].as_str()).collect::<Vec<_>>(), ["400@s.whatsapp.net"]);
            peer.result(&request).await;
            // A LID that changed for a known PN is forced again.
            let request = peer.read().await;
            peer.send(device_response(&request, "200@s.whatsapp.net", Some("810@lid"))).await;
            let request = peer.read().await;
            assert_key(&request, "810@lid", true);
            // A failed refresh is logged; the lookup still returns.
            peer.send(BinaryNode::new("iq").attr("type", "error").attr("id", &request.attrs["id"]).with_content(NodeContent::Children(vec![BinaryNode::new("error").attr("code", "403")]))).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let devices = socket.get_usync_devices(&["100:7@s.whatsapp.net".into(), "200@s.whatsapp.net".into()], true, false).await.unwrap();
        assert_eq!(devices.iter().map(|d| d.jid.as_str()).collect::<Vec<_>>(), ["100:7@s.whatsapp.net", "200@s.whatsapp.net", "200:1@s.whatsapp.net"]);
        let cached = socket.get_usync_devices(&["200@s.whatsapp.net".into()], true, true).await.unwrap();
        assert_eq!(cached[0].device, Some(0)); // Cached source filtering does not change with ignoreZero.
        assert!(!socket.assert_sessions(&["200@s.whatsapp.net".into(), "200@s.whatsapp.net".into()], false).await.unwrap());
        assert!(socket.assert_sessions(&["200:1@s.whatsapp.net".into()], false).await.unwrap());
        assert!(!socket.assert_sessions(&["200:1@s.whatsapp.net".into()], false).await.unwrap());
        assert!(socket.assert_sessions(&["800:1@lid".into(), "800:1@lid".into()], true).await.unwrap());
        socket.invalidate_user_devices(&["200@s.whatsapp.net".into()]).await.unwrap();
        let refreshed = socket.get_usync_devices(&["200@s.whatsapp.net".into()], true, true).await.unwrap();
        assert_eq!(refreshed.iter().map(|d| d.device).collect::<Vec<_>>(), [Some(1)]);
        assert!(matches!(store.get(KeyCategory::DeviceList, &["200".into()]).unwrap().get("200"), Some(KeyValue::DeviceList(devices)) if devices == &["1"]));
        assert!(socket.assert_sessions(&["300:1@s.whatsapp.net".into()], true).await.unwrap());
        assert!(!socket.assert_sessions(&["300:1@s.whatsapp.net".into()], false).await.unwrap());
        assert!(socket.assert_sessions(&["200@s.whatsapp.net".into(), "700:1@lid".into(), "200@s.whatsapp.net".into()], true).await.unwrap());
        assert!(socket.assert_sessions(&["400@s.whatsapp.net".into()], true).await.unwrap());
        assert!(!socket.assert_sessions(&[], false).await.unwrap());
        assert!(socket.get_usync_devices(&["bad".into()], true, false).await.is_err());
        socket.invalidate_user_devices(&["200@s.whatsapp.net".into()]).await.unwrap();
        socket.get_usync_devices(&["200@s.whatsapp.net".into()], true, true).await.unwrap();
        assert_eq!(baileys_rs::signal::mapping::Store::new(store.clone()).get_lid_for_pn("200@s.whatsapp.net").unwrap().as_deref(), Some("810@lid"));
        socket.close().await.unwrap();
        server.await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn device_queries_by_lid_do_not_force_a_session_for_the_echoed_lid() {
    // Upstream #3221 (after 7.2.4): a device query addressed by LID gets the
    // same LID echoed back in <lid val>. That is no LID-PN mapping: nothing is
    // stored and no new session is forced for it.
    fn device_response(request: &BinaryNode, users: &[(&str, &str)]) -> BinaryNode {
        let users = users
            .iter()
            .map(|(user, lid)| {
                BinaryNode::new("user")
                    .attr("jid", *user)
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("devices").with_content(NodeContent::Children(vec![
                            BinaryNode::new("device-list").with_content(NodeContent::Children(
                                vec![BinaryNode::new("device").attr("id", "0")],
                            )),
                        ])),
                        BinaryNode::new("lid").attr("val", *lid),
                    ]))
            })
            .collect();
        BinaryNode::new("iq")
            .attr("id", &request.attrs["id"])
            .attr("type", "result")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("usync").with_content(NodeContent::Children(vec![
                    BinaryNode::new("list").with_content(NodeContent::Children(users)),
                ])),
            ]))
    }
    fn bundle_response(request: &BinaryNode, template: &BinaryNode, jid: &str) -> BinaryNode {
        let mut reply = template.clone();
        reply.attrs.insert("id".into(), request.attrs["id"].clone());
        let Some(NodeContent::Children(list)) = &mut reply.content else {
            unreachable!()
        };
        let Some(NodeContent::Children(users)) = &mut list[0].content else {
            unreachable!()
        };
        users[0].attrs.insert("jid".into(), jid.into());
        reply
    }
    fn key_users(request: &BinaryNode) -> Vec<(String, Option<String>)> {
        request
            .child("key")
            .unwrap()
            .all_children()
            .iter()
            .map(|u| (u.attrs["jid"].clone(), u.attrs.get("reason").cloned()))
            .collect()
    }
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/usync.json")).unwrap();
        let template =
            binary::decode(&hex(fixture["signal"]["bundles"].as_str().unwrap())).unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            // No session yet for the echoed LID: one is created, not forced.
            let request = peer.read().await;
            peer.send(device_response(&request, &[("800@lid", "800@lid")]))
                .await;
            let request = peer.read().await;
            assert_eq!(key_users(&request), [("800@lid".to_string(), None)]);
            peer.send(bundle_response(&request, &template, "800@lid"))
                .await;
            // Asked again: it has a session now, so no prekey fetch at all.
            let request = peer.read().await;
            peer.send(device_response(&request, &[("800@lid", "800@lid")]))
                .await;
            // Mixed: only the new LID-PN mappings force a session, also one
            // the reply carries the other way round (PN in <lid val>).
            let request = peer.read().await;
            peer.send(device_response(
                &request,
                &[
                    ("300@s.whatsapp.net", "700@lid"),
                    ("500@lid", "600@s.whatsapp.net"),
                    ("800@lid", "800@lid"),
                ],
            ))
            .await;
            let request = peer.read().await;
            let identity = Some("identity".to_string());
            assert_eq!(
                key_users(&request),
                [
                    ("700@lid".to_string(), identity.clone()),
                    ("500@lid".to_string(), identity)
                ]
            );
            peer.send(bundle_response(&request, &template, "700@lid"))
                .await;
            let request = peer.read().await;
            peer.result(&request).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mapping = baileys_rs::signal::mapping::Store::new(store.clone());
        socket
            .get_usync_devices(&["800@lid".into()], false, false)
            .await
            .unwrap();
        socket
            .get_usync_devices(&["800@lid".into()], false, false)
            .await
            .unwrap();
        assert_eq!(mapping.get_pn_for_lid("800@lid").unwrap(), None);
        socket
            .get_usync_devices(
                &[
                    "300@s.whatsapp.net".into(),
                    "500@lid".into(),
                    "800@lid".into(),
                ],
                false,
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            mapping
                .get_lid_for_pn("300@s.whatsapp.net")
                .unwrap()
                .as_deref(),
            Some("700@lid")
        );
        assert_eq!(
            mapping
                .get_lid_for_pn("600@s.whatsapp.net")
                .unwrap()
                .as_deref(),
            Some("500@lid")
        );
        // Marks where the server stops; any extra request above would land here.
        socket.query(query("end"), None).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_recipient_fanout_sends_encrypted_payloads_to_peer_and_own_device() {
    use baileys_rs::{messages, proto, relay, signal::direct};
    fn receiver() -> (direct::Repository, direct::Bundle) {
        let store = SqliteAuthStore::in_memory().unwrap();
        let credentials = Credentials::generate().unwrap();
        store.save_credentials(&credentials).unwrap();
        let bundle = direct::Bundle {
            registration_id: credentials.registration_id.into(),
            identity: baileys_rs::crypto::signal_public_key(
                &credentials.signed_identity_key.public,
            )
            .unwrap()
            .to_vec(),
            signed: direct::PublicPreKey {
                id: credentials.signed_pre_key.key_id,
                public: baileys_rs::crypto::signal_public_key(
                    &credentials.signed_pre_key.key_pair.public,
                )
                .unwrap()
                .to_vec(),
            },
            signature: credentials.signed_pre_key.signature.clone(),
            pre_key: None,
        };
        (direct::Repository::new(store), bundle)
    }
    timeout(Duration::from_secs(8), async {
        use prost::Message as _;
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let creds = store.load_credentials().unwrap();
        let (remote, remote_bundle) = receiver();
        let (own, own_bundle) = receiver();
        let content = proto::Message {
            conversation: Some("encrypted recipient fanout".into()),
            ..Default::default()
        };
        let dsm = relay::device_sent_message("200@s.whatsapp.net", &content);
        let expected_identity =
            relay::encode_device_identity(creds.account.as_ref().unwrap(), true);
        let server_content = content.clone();
        let server_dsm = dsm.clone();
        let me = creds.me_id().unwrap().to_owned();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let stanza = peer.read().await;
            assert_eq!(stanza.tag, "message");
            assert_eq!(stanza.attrs["id"], "FANOUT");
            assert_eq!(stanza.attrs["type"], "text");
            assert_eq!(
                stanza.child_buffer("device-identity"),
                Some(expected_identity.as_slice())
            );
            let nodes = stanza.child("participants").unwrap().all_children();
            assert_eq!(nodes.len(), 2);
            for node in nodes {
                let ciphertext = node.child_buffer("enc").unwrap();
                assert_eq!(node.child("enc").unwrap().attrs["type"], "pkmsg");
                let (repository, expected) = if node.attrs["jid"] == "200:1@s.whatsapp.net" {
                    (&remote, &server_content)
                } else {
                    assert_eq!(node.attrs["jid"], "123456789:2@s.whatsapp.net");
                    (&own, &server_dsm)
                };
                let decrypted = repository
                    .decrypt(&me, direct::MessageType::PreKey, ciphertext)
                    .unwrap();
                assert_eq!(
                    proto::Message::decode(messages::unpad(&decrypted).unwrap()).unwrap(),
                    *expected
                );
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let repository = direct::Repository::new(store);
        repository
            .inject_session("200:1@s.whatsapp.net", &remote_bundle)
            .unwrap();
        repository
            .inject_session("123456789:2@s.whatsapp.net", &own_bundle)
            .unwrap();
        let fanout = socket
            .create_participant_nodes(
                vec![
                    "200:1@s.whatsapp.net".into(),
                    "300:1@s.whatsapp.net".into(),
                    "123456789:2@s.whatsapp.net".into(),
                ],
                content.clone(),
                Default::default(),
                Some(dsm),
            )
            .await
            .unwrap();
        assert!(fanout.should_include_device_identity);
        assert_eq!(fanout.failures.len(), 1);
        assert_eq!(fanout.failures[0].jid, "300:1@s.whatsapp.net");
        let stanza = BinaryNode::new("message")
            .attr("id", "FANOUT")
            .attr("to", "200@s.whatsapp.net")
            .attr("type", relay::message_type(Some(&content)))
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("participants").with_content(NodeContent::Children(fanout.nodes)),
                BinaryNode::new("device-identity").with_content(NodeContent::Bytes(
                    relay::encode_device_identity(creds.account.as_ref().unwrap(), true),
                )),
            ]));
        socket.send_node(stanza).await.unwrap();
        assert!(
            socket
                .create_participant_nodes(vec![], content, Default::default(), None)
                .await
                .unwrap()
                .nodes
                .is_empty()
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn encrypted_login_queries_errors_and_shutdown() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        use baileys_rs::auth::KeyMutation;
        let direct_fixture: serde_json::Value = serde_json::from_str(include_str!("fixtures/direct.json")).unwrap();
        let original_session = direct_fixture["initial"]["alice"].clone();
        store.set(&[KeyMutation::put("123456789.7", KeyValue::Session(original_session.clone()))]).unwrap();
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.payload.username, Some(123456789));
            assert_eq!(peer.payload.device, Some(7));
            assert!(peer.payload.device_pairing_data.is_none());
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let a = peer.read().await;
            let b = peer.read().await;
            peer.send_many(&[
                BinaryNode::new("iq")
                    .attr("id", &b.attrs["id"])
                    .attr("type", "result"),
                BinaryNode::new("iq")
                    .attr("id", &a.attrs["id"])
                    .attr("type", "result"),
            ])
            .await;
            let bad = peer.read().await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &bad.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error")
                            .attr("code", "403")
                            .attr("text", "denied"),
                    ])),
            )
            .await;
            let pending = peer.read().await;
            assert_eq!(pending.attrs["id"], "pending");
            peer.send(BinaryNode::new("stream:error").attr("code", "515"))
                .await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        assert_eq!(socket.state(), ConnectionState::Open);
        let (a, b) = tokio::join!(
            socket.query(query("a"), None),
            socket.query(query("b"), None)
        );
        assert_eq!(a.unwrap().attrs["id"], "a");
        assert_eq!(b.unwrap().attrs["id"], "b");
        assert_eq!(
            socket
                .query(query("bad"), None)
                .await
                .unwrap_err()
                .status_code(),
            Some(403)
        );
        assert!(matches!(
            socket.query(query("pending"), None).await,
            Err(Error::Closed(515))
        ));
        event(&mut events, |e| {
            matches!(e, Event::Connection(ConnectionState::Closed { code: 515, message, initiated_by: None }) if message == "Stream Errored (restart required)")
        })
        .await;
        assert_eq!(
            store
                .load_credentials()
                .unwrap()
                .me
                .as_ref()
                .unwrap()
                .lid
                .as_deref(),
            Some("987654:7@lid")
        );
        let mappings = baileys_rs::signal::mapping::Store::new(store.clone());
        assert_eq!(mappings.get_lid_for_pn("123456789:7@s.whatsapp.net").unwrap().as_deref(), Some("987654:7@lid"));
        use baileys_rs::auth::{KeyStore,KeyCategory,KeyValue};
        // Upstream master #3269: login no longer writes our own device list.
        assert!(store.get(KeyCategory::DeviceList, &["123456789".into()]).unwrap().is_empty());
        assert!(store.get(KeyCategory::Session, &["123456789.7".into()]).unwrap().is_empty());
        assert!(matches!(store.get(KeyCategory::Session, &["987654_1.7".into()]).unwrap().get("987654_1.7"), Some(KeyValue::Session(value)) if value == &original_session));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// ws reports a transport that ends without a close frame only as 'close',
/// so upstream ends with Connection Terminated rather than a WebSocket Error.
#[tokio::test]
async fn transport_ending_without_close_frame_is_connection_terminated() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            peer.read().await;
            // Dropping the stream closes the TCP connection without a close frame.
            drop(peer);
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        event(&mut events, |e| {
            matches!(e, Event::Connection(ConnectionState::Closed { code: 428, message, initiated_by: None }) if message == "Connection Terminated")
        })
        .await;
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prekeys_are_uploaded_and_acknowledged_before_open() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.initialize_session = true;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let count = peer.read().await;
            assert!(count.child("count").is_some());
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &count.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("count").attr("value", "1"),
                    ])),
            )
            .await;
            let upload = peer.read().await;
            assert_eq!(upload.child("list").unwrap().all_children().len(), 812);
            assert_eq!(upload.child_buffer("type"), Some([5].as_slice()));
            peer.result(&upload).await;
            let active = peer.read().await;
            assert!(active.child("active").is_some());
            peer.result(&active).await;
            let media = peer.read().await;
            assert_media_conn(&media);
            peer.send(
                BinaryNode::new("iq")
                    .attr("type", "result")
                    .attr("id", &media.attrs["id"])
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("media_conn")
                            .attr("auth", "token")
                            .attr("ttl", "300")
                            .with_content(NodeContent::Children(vec![
                                BinaryNode::new("host")
                                    .attr("hostname", "media-assigned.whatsapp.net"),
                                BinaryNode::new("host").attr("hostname", "mmg.whatsapp.net"),
                            ])),
                    ])),
            )
            .await;
            assert!(peer.read().await.child("unified_session").is_some());
            // Upstream master a980b747: the keys are checked after the
            // connection opens. An empty digest is malformed: no upload.
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some());
            peer.send(
                BinaryNode::new("iq")
                    .attr("type", "result")
                    .attr("id", &digest.attrs["id"])
                    .with_content(NodeContent::Children(vec![BinaryNode::new("digest")])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        // The first host becomes the media host before the connection opens.
        assert_eq!(socket.media_host().await, "media-assigned.whatsapp.net");
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.next_pre_key_id, 813);
        assert_eq!(creds.first_unuploaded_pre_key_id, 813);
        socket.close().await.unwrap();
        assert_eq!(
            socket.state(),
            ConnectionState::Closed {
                code: 428,
                message: "Connection Closed".into(),
                initiated_by: None,
            }
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn query_timeout_cancellation_duplicate_and_capacity_cleanup() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.max_pending_queries = 1;
        let (seen_tx, mut seen) = tokio::sync::mpsc::channel(8);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            for _ in 0..4 {
                let node = peer.read().await;
                seen_tx.send(node.attrs["id"].clone()).await.unwrap();
                if node.attrs["id"] == "done" {
                    peer.result(&node).await;
                }
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        // As upstream 7.1.0: a timeout says which query and how long (408).
        let timed_out = socket
            .query(query("timeout"), Some(Duration::from_millis(35)))
            .await
            .unwrap_err();
        assert_eq!(timed_out.status_code(), Some(408));
        assert!(matches!(
            &timed_out,
            Error::QueryTimeout { msg_id, timeout_ms: 35 } if msg_id == "timeout"
        ));
        assert_eq!(seen.recv().await.unwrap(), "timeout");
        let clone = socket.clone();
        let cancelled = tokio::spawn(async move { clone.query(query("cancel"), None).await });
        assert_eq!(seen.recv().await.unwrap(), "cancel");
        // A tag that is already waiting is refused with a 409.
        let duplicate = socket.query(query("cancel"), None).await.unwrap_err();
        assert_eq!(duplicate.status_code(), Some(409));
        assert!(matches!(
            &duplicate,
            Error::DuplicateQuery { msg_id } if msg_id == "cancel"
        ));
        assert!(matches!(
            socket.query(query("full"), None).await,
            Err(Error::PendingLimit)
        ));
        cancelled.abort();
        let _ = cancelled.await;
        // Cancellation and new commands use different channels; allow maintenance to observe the closed receiver.
        tokio::time::sleep(Duration::from_millis(40)).await;
        let clone = socket.clone();
        let cancelled = tokio::spawn(async move { clone.query(query("cancel"), None).await });
        assert_eq!(seen.recv().await.unwrap(), "cancel");
        cancelled.abort();
        let _ = cancelled.await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(socket.query(query("done"), None).await.is_ok());
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn qr_pairing_persistence_and_reconnect_routing() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert!(peer.payload.device_pairing_data.is_some());
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", "qr")
                    .attr("type", "set")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("pair-device").with_content(NodeContent::Children(vec![
                            BinaryNode::new("ref")
                                .with_content(NodeContent::Bytes(b"ref".to_vec())),
                        ])),
                    ])),
            )
            .await;
            assert_eq!(peer.read().await.attrs["type"], "result");
            let fixture: serde_json::Value =
                serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
            // The fixture is a business account: its name goes to the server
            // before the reply.
            peer.send(
                binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap(),
            )
            .await;
            let presence = peer.read().await;
            assert_eq!(presence.tag, "presence");
            assert_eq!(presence.attrs.get("name").map(String::as_str), Some("Test"));
            // Upstream 7.4.0 (#3642): with the availability, not a typeless node.
            assert!(presence.attrs.contains_key("type"), "{presence:?}");
            let reply = peer.read().await;
            assert_eq!(reply.attrs["type"], "result");
            assert!(reply.child("pair-device-sign").is_some());
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send_many(&[
                BinaryNode::new("ib").with_content(NodeContent::Children(vec![
                    BinaryNode::new("edge_routing").with_content(NodeContent::Children(vec![
                        BinaryNode::new("routing_info")
                            .with_content(NodeContent::Bytes(b"route".to_vec())),
                    ])),
                ])),
                BinaryNode::new("stream:error").attr("code", "515"),
            ])
            .await;
            peer.closed().await;
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.routing, Some(b"route".to_vec()));
            assert_eq!(peer.payload.username, Some(123456789));
            assert!(peer.payload.device_pairing_data.is_none());
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            peer.closed().await;
        });
        let (_socket, mut events) = Socket::connect(config.clone(), store.clone())
            .await
            .unwrap();
        let qr = event(&mut events, |e| matches!(e, Event::Qr(_))).await;
        let Event::Qr(qr) = qr else { unreachable!() };
        assert!(qr.contains("#ref,"));
        assert!(!format!("{:?}", Event::Qr(qr)).contains("ref,"));
        event(&mut events, |e| matches!(e, Event::PairingComplete)).await;
        event(&mut events, |e| {
            matches!(e, Event::Connection(ConnectionState::Closed { code: 515, message, initiated_by: None }) if message == "Stream Errored (restart required)")
        })
        .await;
        let creds = store.load_credentials().unwrap();
        assert!(creds.account.is_some());
        assert_eq!(creds.routing_info, Some(b"route".to_vec()));
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream master #3595 (f837f9aa): the first login after pairing in this
/// process uploads the pre-keys without asking how many the server has. A
/// store opened again, as after a restart, asks.
#[tokio::test]
async fn the_first_login_after_pairing_uploads_without_counting() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, mut config) = listener().await;
        config.initialize_session = true;
        // The rest of the login, after the keys: `active`, media hosts, the
        // unified session and the digest.
        async fn finish_login(peer: &mut Peer) {
            let active = peer.read().await;
            assert!(active.child("active").is_some(), "{active:?}");
            peer.result(&active).await;
            let media = peer.read().await;
            assert_media_conn(&media);
            peer.result(&media).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some(), "{digest:?}");
            peer.send(error_reply(&digest)).await;
        }
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", "qr")
                    .attr("type", "set")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("pair-device").with_content(NodeContent::Children(vec![
                            BinaryNode::new("ref")
                                .with_content(NodeContent::Bytes(b"ref".to_vec())),
                        ])),
                    ])),
            )
            .await;
            assert_eq!(peer.read().await.attrs["type"], "result");
            let fixture: serde_json::Value =
                serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
            peer.send(
                binary::decode(&hex(fixture["pair"][0]["stanza"].as_str().unwrap())).unwrap(),
            )
            .await;
            assert_eq!(peer.read().await.tag, "presence");
            assert!(peer.read().await.child("pair-device-sign").is_some());
            assert!(peer.read().await.child("unified_session").is_some());
            peer.send(BinaryNode::new("stream:error").attr("code", "515"))
                .await;
            peer.closed().await;
            // The first login: the keys go up at once.
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let upload = peer.read().await;
            assert!(upload.child("count").is_none(), "{upload:?}");
            assert_eq!(upload.child("list").unwrap().all_children().len(), 812);
            peer.result(&upload).await;
            finish_login(&mut peer).await;
            peer.closed().await;
            // The mark is used up: the next login asks, and so does a store
            // opened again.
            for _ in 0..2 {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.send(BinaryNode::new("success")).await;
                let count = peer.read().await;
                assert!(count.child("count").is_some(), "{count:?}");
                peer.send(count_reply(&count, "812")).await;
                finish_login(&mut peer).await;
                peer.closed().await;
            }
        });
        let (_socket, mut events) = Socket::connect(config.clone(), store.clone())
            .await
            .unwrap();
        event(&mut events, |e| matches!(e, Event::PairingComplete)).await;
        event(&mut events, |e| {
            matches!(
                e,
                Event::Connection(ConnectionState::Closed { code: 515, .. })
            )
        })
        .await;
        let (socket, _) = Socket::connect(config.clone(), store.clone())
            .await
            .unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.first_unuploaded_pre_key_id, 813);
        socket.close().await.unwrap();
        let (socket, _) = Socket::connect(config.clone(), store.clone())
            .await
            .unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        socket.close().await.unwrap();
        // A store opened again holds no mark, even for the same account.
        drop(store);
        let reopened = SqliteAuthStore::open(temp.path()).unwrap();
        let (socket, _) = Socket::connect(config, reopened).await.unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn qr_rotation_and_expiry_are_terminal() {
    timeout(Duration::from_secs(5), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, mut config) = listener().await;
        config.qr_timeout = Some(Duration::from_millis(35));
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", "qr")
                    .attr("type", "set")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("pair-device").with_content(NodeContent::Children(
                            ["first", "second"]
                                .map(|r| {
                                    BinaryNode::new("ref")
                                        .with_content(NodeContent::Bytes(r.as_bytes().to_vec()))
                                })
                                .to_vec(),
                        )),
                    ])),
            )
            .await;
            peer.read().await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        for reference in ["first,", "second,"] {
            let Event::Qr(qr) = event(&mut events, |e| matches!(e, Event::Qr(_))).await else {
                unreachable!()
            };
            assert!(qr.contains(&format!("#{reference}")));
        }
        event(&mut events, |e| {
            matches!(e, Event::Connection(ConnectionState::Closed { code: 408, message, initiated_by: None }) if message == "QR refs attempts ended")
        })
        .await;
        assert!(matches!(
            socket.wait_for_open(Duration::from_secs(1)).await,
            Err(Error::Closed(408))
        ));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dropping_last_handle_stops_actor_and_keepalive_pings() {
    timeout(Duration::from_secs(5), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.keep_alive_interval = Duration::from_millis(35);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            let ping = peer.read().await;
            assert!(ping.child("ping").is_some());
            assert_eq!(ping.attrs["xmlns"], "w:p");
            peer.result(&ping).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        event(&mut events, |e| matches!(e,Event::Node(n) if n.tag=="iq")).await;
        drop(socket);
        event(&mut events, |e| {
            matches!(e, Event::Connection(ConnectionState::Closed { code: 428, message, initiated_by: None }) if message == "Connection Closed")
        })
        .await;
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn phone_pairing_persists_derived_secret_after_finish_ack() {
    timeout(Duration::from_secs(30), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, mut config) = listener().await;
        // The code's key stretching and the reply can take seconds on a busy machine.
        config.query_timeout = Duration::from_secs(10);
        let (secret_tx, secret_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            let request = peer.read().await;
            let reg = request.child("link_code_companion_reg").unwrap();
            assert_eq!(reg.attrs["stage"], "companion_hello");
            let wrapped = reg
                .child_buffer("link_code_pairing_wrapped_companion_ephemeral_pub")
                .unwrap();
            let key = baileys_rs::crypto::derive_pairing_code_key("ABCDEFGH", &wrapped[..32]);
            let companion =
                baileys_rs::crypto::aes_decrypt_ctr(&wrapped[48..], &key, &wrapped[32..48])
                    .unwrap();
            assert_eq!(companion, credentials().pairing_ephemeral_key_pair.public);
            peer.result(&request).await;
            let fixture: serde_json::Value =
                serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
            let mut notification =
                binary::decode(&hex(fixture["phone"]["notification"].as_str().unwrap())).unwrap();
            notification
                .attrs
                .insert("id".into(), "phone-notify".into());
            notification
                .attrs
                .insert("type".into(), "link_code_companion_reg".into());
            notification
                .attrs
                .insert("from".into(), "@s.whatsapp.net".into());
            let mut incomplete = notification.clone();
            // A notification for another stage is acked and is not taken for the phone's answer (upstream 7.2.2, #3104).
            let mut early = notification.clone();
            early.attrs.insert("id".into(), "phone-early".into());
            if let Some(NodeContent::Children(children)) = &mut early.content {
                children[0].attrs.insert("stage".into(), "other".into());
            }
            peer.send(early).await;
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "phone-early");
            peer.send(notification).await;
            let finish = peer.read().await;
            let reg = finish.child("link_code_companion_reg").unwrap();
            assert_eq!(reg.attrs["stage"], "companion_finish");
            let bytes = reg
                .child_buffer("link_code_pairing_wrapped_key_bundle")
                .unwrap();
            // The fixture's primary ephemeral/identity key is synthetic private [42;32].
            let primary = KeyPair::from_private([42; 32]);
            let shared = primary.shared_key(&companion).unwrap();
            let expanded = baileys_rs::crypto::hkdf(
                &shared,
                32,
                Some(&bytes[..32]),
                b"link_code_pairing_key_bundle_encryption_key",
            )
            .unwrap();
            let plain =
                baileys_rs::crypto::aes_decrypt_gcm(&bytes[44..], &expanded, &bytes[32..44], b"")
                    .unwrap();
            assert_eq!(&plain[..32], credentials().signed_identity_key.public);
            assert_eq!(&plain[32..64], primary.public);
            let identity_shared = primary.shared_key(&plain[..32]).unwrap();
            let adv = baileys_rs::crypto::hkdf(
                &[shared.as_slice(), identity_shared.as_slice(), &plain[64..]].concat(),
                32,
                None,
                b"adv_secret",
            )
            .unwrap();
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "phone-notify");
            assert_eq!(ack.attrs["type"], "link_code_companion_reg");
            // A registration notification the handler cannot use is logged
            // and acknowledged, as upstream's onUnexpectedError, and the
            // pairing continues on the same connection.
            incomplete
                .attrs
                .insert("id".into(), "phone-notify-2".into());
            if let Some(NodeContent::Children(children)) = &mut incomplete.content
                && let Some(reg) = children
                    .iter_mut()
                    .find(|c| c.tag == "link_code_companion_reg")
                && let Some(NodeContent::Children(fields)) = &mut reg.content
            {
                fields.retain(|f| f.tag != "primary_identity_pub");
            }
            peer.send(incomplete).await;
            let ack = peer.read().await;
            assert_eq!(ack.tag, "ack");
            assert_eq!(ack.attrs["id"], "phone-notify-2");
            peer.result(&finish).await;
            secret_tx.send(adv).unwrap();
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        assert_eq!(
            socket
                .request_pairing_code("123456789", Some("ABCDEFGH".into()))
                .await
                .unwrap(),
            "ABCDEFGH"
        );
        let secret = secret_rx.await.unwrap();
        loop {
            event(&mut events, |e| matches!(e, Event::CredentialsUpdated)).await;
            if store.load_credentials().unwrap().registered {
                break;
            }
        }
        use base64::Engine;
        assert_eq!(
            store.load_credentials().unwrap().adv_secret_key,
            base64::engine::general_purpose::STANDARD.encode(secret)
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.1, #3016: a code the server refuses can never link, so the
/// request fails and leaves no account behind.
#[tokio::test]
async fn a_refused_or_unanswered_pairing_code_request_fails_and_is_taken_back() {
    timeout(Duration::from_secs(30), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, mut config) = listener().await;
        config.query_timeout = Duration::from_millis(300);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            let refused = peer.read().await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &refused.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error")
                            .attr("code", "429")
                            .attr("text", "rate-overlimit"),
                    ])),
            )
            .await;
            // The second is answered, the third is not.
            let accepted = peer.read().await;
            peer.result(&accepted).await;
            peer.read().await;
            // The fourth is open when the connection ends.
            peer.read().await;
            peer.send(BinaryNode::new("stream:error").attr("code", "503"))
                .await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        let state = || {
            let creds = store.load_credentials().unwrap();
            (creds.pairing_code.clone(), creds.me.clone().map(|me| me.id))
        };
        let error = socket
            .request_pairing_code("123456789", Some("REFUSED1".into()))
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(429), "{error}");
        assert_eq!(state(), (None, None));
        socket
            .request_pairing_code("123456789", Some("ACCEPTED".into()))
            .await
            .unwrap();
        let accepted = (
            Some("ACCEPTED".to_owned()),
            Some("123456789@s.whatsapp.net".to_owned()),
        );
        assert_eq!(state(), accepted);
        // An unanswered request puts the earlier one back.
        for code in ["TIMEOUT1", "CLOSED01"] {
            assert!(
                socket
                    .request_pairing_code("987654321", Some(code.into()))
                    .await
                    .is_err()
            );
            assert_eq!(state(), accepted, "{code}");
        }
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.1, #3020.
#[tokio::test]
async fn a_registration_refresh_rotates_the_secret_and_shows_the_same_reference() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, config) = listener().await;
        let refresh = |id: &str, child: &str| {
            BinaryNode::new("notification")
                .attr("id", id)
                .attr("from", "@s.whatsapp.net")
                .attr("type", "companion_reg_refresh")
                .with_content(NodeContent::Children(vec![BinaryNode::new(child)]))
        };
        let nodes = [
            refresh("N1", "companion_reg_refresh"),
            refresh("N2", "pair-device-rotate-qr"),
            refresh("N3", "other"),
            refresh("N4", "companion_reg_refresh"),
        ];
        let (next, mut step) = tokio::sync::mpsc::channel::<()>(1);
        let (acked, mut done) = tokio::sync::mpsc::channel::<()>(1);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", "qr")
                    .attr("type", "set")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("pair-device").with_content(NodeContent::Children(
                            ["first", "second"]
                                .map(|r| {
                                    BinaryNode::new("ref")
                                        .with_content(NodeContent::Bytes(r.as_bytes().to_vec()))
                                })
                                .to_vec(),
                        )),
                    ])),
            )
            .await;
            peer.read().await;
            for (index, node) in nodes.into_iter().enumerate() {
                step.recv().await.unwrap();
                if index == 3 {
                    let request = peer.read().await;
                    peer.result(&request).await;
                    step.recv().await.unwrap();
                }
                let id = node.attrs["id"].clone();
                peer.send(node).await;
                let ack = peer.read().await;
                assert_eq!((ack.tag.as_str(), &ack.attrs["id"]), ("ack", &id));
                assert_eq!(ack.attrs["class"], "notification");
                acked.send(()).await.unwrap();
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let secret = || store.load_credentials().unwrap().adv_secret_key.clone();
        let mut last = secret();
        let Event::Qr(qr) = event(&mut events, |e| matches!(e, Event::Qr(_))).await else {
            unreachable!()
        };
        assert!(qr.contains("#first,") && qr.contains(&last));
        for _ in 0..2 {
            next.send(()).await.unwrap();
            let Event::Qr(qr) = event(&mut events, |e| matches!(e, Event::Qr(_))).await else {
                unreachable!()
            };
            let rotated = secret();
            assert_ne!(rotated, last);
            assert!(qr.contains("#first,") && qr.contains(&rotated));
            last = rotated;
            done.recv().await.unwrap();
        }
        // Without an expected child, and while a pairing code is pending, it
        // stays; both are still acknowledged.
        next.send(()).await.unwrap();
        done.recv().await.unwrap();
        next.send(()).await.unwrap();
        socket
            .request_pairing_code("123456789", None)
            .await
            .unwrap();
        next.send(()).await.unwrap();
        done.recv().await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
        assert_eq!(secret(), last);
        while let Ok(event) = events.try_recv() {
            assert!(!matches!(event, Event::Qr(_)));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_busy_server_gets_the_same_keys_again_and_a_missing_digest_uploads_nothing() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.initialize_session = true;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("t", "1700000000"))
                .await;
            let count = peer.read().await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &count.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("count").attr("value", "1"),
                    ])),
            )
            .await;
            let upload = peer.read().await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &upload.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error").attr("code", "503"),
                    ])),
            )
            .await;
            let retry = peer.read().await;
            assert_eq!(retry.content, upload.content);
            peer.result(&retry).await;
            let active = peer.read().await;
            assert!(active.child("active").is_some());
            peer.result(&active).await;
            // A failed media_conn pre-fetch is only logged; the connection opens.
            let media = peer.read().await;
            assert_media_conn(&media);
            peer.send(error_reply(&media)).await;
            let unified = peer.read().await;
            let id: i128 = unified.child("unified_session").unwrap().attrs["id"]
                .parse()
                .unwrap();
            let expected =
                (1700000000000_i128 + 3 * 24 * 60 * 60 * 1000) % (7 * 24 * 60 * 60 * 1000);
            assert!((id - expected).abs() < 3000);
            // Upstream master #3397: a reply without a digest is an error,
            // and uploads nothing.
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some());
            peer.result(&digest).await;
            // No upload follows (the credentials below show it).
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(5)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let creds = store.load_credentials().unwrap();
        assert_eq!(creds.next_pre_key_id, 813);
        assert_eq!(creds.first_unuploaded_pre_key_id, 813);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.1.0's media_conn query, sent after the passive IQ and before
/// the connection opens (#2588).
fn assert_media_conn(node: &BinaryNode) {
    assert_eq!(node.tag, "iq");
    assert_eq!(node.attrs["type"], "set");
    assert_eq!(node.attrs["xmlns"], "w:m");
    assert_eq!(node.attrs["to"], "@s.whatsapp.net");
    assert!(node.child("media_conn").is_some(), "{node:?}");
}
fn count_reply(count: &BinaryNode, value: &str) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &count.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("count").attr("value", value),
        ]))
}
fn error_reply(request: &BinaryNode) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "error")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("error").attr("code", "500"),
        ]))
}
fn sqlite(temp: &tempfile::TempDir) -> rusqlite::Connection {
    rusqlite::Connection::open(temp.path().join("auth.sqlite3")).unwrap()
}

/// Upstream catches a failure to generate pre-keys at startup, logs it and
/// carries on with the passive IQ; it does not end the connection.
#[tokio::test]
async fn prekey_generation_failure_at_startup_still_opens() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let before = store.load_credentials().unwrap().next_pre_key_id;
        sqlite(&temp)
            .execute_batch(
                "CREATE TRIGGER no_prekeys BEFORE INSERT ON signal_keys WHEN NEW.category='pre-key'
                 BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
            )
            .unwrap();
        let (listener, mut config) = listener().await;
        config.initialize_session = true;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let count = peer.read().await;
            peer.send(count_reply(&count, "0")).await;
            // No upload: generating the keys failed.
            let active = peer.read().await;
            assert!(active.child("active").is_some());
            peer.result(&active).await;
            let media = peer.read().await;
            assert_media_conn(&media);
            peer.result(&media).await;
            assert!(peer.read().await.child("unified_session").is_some());
            // Upstream master a980b747: the keys are checked after the
            // connection opens. An empty digest is malformed: no upload.
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some());
            peer.send(
                BinaryNode::new("iq")
                    .attr("type", "result")
                    .attr("id", &digest.attrs["id"])
                    .with_content(NodeContent::Children(vec![BinaryNode::new("digest")])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        assert_eq!(store.load_credentials().unwrap().next_pre_key_id, before);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// The same when the store cannot be read for the current pre-key.
#[tokio::test]
async fn prekey_store_failure_at_startup_still_opens() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.initialize_session = true;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let count = peer.read().await;
            sqlite(&temp)
                .execute_batch("ALTER TABLE signal_keys RENAME TO gone;")
                .unwrap();
            peer.send(count_reply(&count, "100")).await;
            let active = peer.read().await;
            assert!(active.child("active").is_some());
            peer.result(&active).await;
            let media = peer.read().await;
            assert_media_conn(&media);
            peer.result(&media).await;
            assert!(peer.read().await.child("unified_session").is_some());
            // Upstream master a980b747: the keys are checked after the
            // connection opens. An empty digest is malformed: no upload.
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some());
            peer.send(
                BinaryNode::new("iq")
                    .attr("type", "result")
                    .attr("id", &digest.attrs["id"])
                    .with_content(NodeContent::Children(vec![BinaryNode::new("digest")])),
            )
            .await;
            peer.closed().await;
            temp
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream's failed passive IQ skips the media hosts; the digest check
/// runs after the open.
#[tokio::test]
async fn a_failed_passive_iq_still_checks_the_keys_after_opening() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.initialize_session = true;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let count = peer.read().await;
            peer.send(count_reply(&count, "100")).await;
            let active = peer.read().await;
            assert!(active.child("active").is_some());
            peer.send(error_reply(&active)).await;
            // Straight to the open connection's first stanza; upstream
            // master checks the keys after it all the same.
            assert!(peer.read().await.child("unified_session").is_some());
            let digest = peer.read().await;
            assert!(digest.child("digest").is_some());
            peer.send(error_reply(&digest)).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(3)).await.unwrap();
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejects_untrusted_server_before_client_finish() {
    timeout(Duration::from_secs(5), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, false);
        let (listener, mut config) = listener().await;
        config.noise.certificate_public_key = KeyPair::from_private([99; 32]).public;
        let server = tokio::spawn(async move {
            Peer::accept(listener.accept().await.unwrap().0).await;
        });
        assert!(matches!(
            Socket::connect(config, store).await,
            Err(Error::Noise(baileys_rs::noise::Error::Certificate(_)))
        ));
        // The test peer expects client_finish; dropping the rejected connection ends its task.
        assert!(server.await.unwrap_err().is_panic());
    })
    .await
    .unwrap();
}

#[test]
fn callback_names_match_upstream_router() {
    let node = BinaryNode::new("notification")
        .attr("type", "encrypt")
        .with_content(NodeContent::Children(vec![BinaryNode::new("count")]));
    assert_eq!(
        baileys_rs::socket::callback_names(&node),
        [
            "CB:notification,type:encrypt,count",
            "CB:notification,type:encrypt",
            "CB:notification,type",
            "CB:notification,,count",
            "CB:notification"
        ]
    );
}

#[tokio::test]
async fn privacy_token_issuance_uses_encrypted_query() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let request = peer.read().await;
            assert_eq!(request.attrs["xmlns"], "privacy");
            assert_eq!(request.attrs["to"], "@s.whatsapp.net");
            assert_eq!(request.attrs["type"], "set");
            let token = request.child("tokens").unwrap().child("token").unwrap();
            assert_eq!(token.attrs["jid"], "100@s.whatsapp.net");
            assert_eq!(token.attrs["t"], "1700000000");
            assert_eq!(token.attrs["type"], "trusted_contact");
            let mut result = BinaryNode::new("iq")
                .attr("id", &request.attrs["id"])
                .attr("type", "result");
            result.content = Some(NodeContent::Children(vec![
                BinaryNode::new("tokens").with_content(NodeContent::Children(vec![
                    BinaryNode::new("token")
                        .attr("jid", "100@s.whatsapp.net")
                        .attr("t", "1700000000")
                        .attr("type", "trusted_contact")
                        .with_content(NodeContent::Bytes(vec![1, 2, 3])),
                ])),
            ]));
            peer.send(result).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let result = socket
            .issue_privacy_tokens(&["100:7@c.us".into()], Some(1700000000))
            .await
            .unwrap();
        let repository = baileys_rs::privacy::Repository::new(store);
        assert_eq!(
            repository.store_from_iq(&result, "").unwrap(),
            ["100@s.whatsapp.net"]
        );
        assert_eq!(
            repository.build_content("100@s.whatsapp.net", vec![], 1700000000)[0].content,
            Some(NodeContent::Bytes(vec![1, 2, 3]))
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn group_operations_match_original_requests_over_encrypted_transport() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, config) = listener().await;
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/groups.json")).unwrap();
        let operations = fixture["operations"].as_array().unwrap().clone();
        let expected = operations.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for case in operations {
                for (wire, response) in case["requests"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .zip(case["responses"].as_array().unwrap())
                {
                    let request = peer.read().await;
                    let id = request.attrs["id"].clone();
                    group_operations::assert_request(request, wire.as_str().unwrap());
                    let mut result =
                        binary::decode(&group_operations::hex(response.as_str().unwrap())).unwrap();
                    result.attrs.insert("id".into(), id);
                    peer.send(result).await;
                }
            }
            let missing = peer.read().await;
            peer.result(&missing).await;
            let denied = peer.read().await;
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &denied.attrs["id"])
                    .attr("type", "error")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("error")
                            .attr("code", "403")
                            .attr("text", "synthetic denial"),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        for case in expected {
            assert_eq!(
                json_numbers::canonical(&group_metadata_74::without_v7_4_fields(
                    &group_operations::execute(&socket, &case).await.unwrap(),
                    &case["expected"]
                )),
                json_numbers::canonical(&case["expected"]),
                "{}",
                case["method"]
            );
            if case["method"] == "groupFetchAllParticipating" {
                loop {
                    if let Event::GroupsUpdated(groups) = events.recv().await.unwrap() {
                        let expected = &case["events"][0]["data"];
                        assert_eq!(
                            json_numbers::canonical(&group_metadata_74::without_v7_4_fields(
                                &serde_json::to_value(groups).unwrap(),
                                expected
                            )),
                            json_numbers::canonical(expected)
                        );
                        break;
                    }
                }
            }
        }
        // Refused before anything is sent (upstream's Boom 400): the server
        // reads the metadata query next.
        assert_eq!(
            socket
                .group_report_message_to_admins("12345@g.us", "")
                .await
                .unwrap_err()
                .status_code(),
            Some(400)
        );
        assert_eq!(
            socket
                .group_metadata("missing@g.us")
                .await
                .unwrap_err()
                .status_code(),
            Some(500)
        );
        assert_eq!(
            socket
                .group_metadata("denied@g.us")
                .await
                .unwrap_err()
                .status_code(),
            Some(403)
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn newsletter_relay_sends_unpadded_plaintext_and_honors_early_return() {
    use prost::Message as _;
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, config) = listener().await;
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/relay-stanza.json")).unwrap();
        let cases = fixture["newsletters"].as_array().unwrap().clone();
        let inputs = cases.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for (index, case) in cases.iter().enumerate() {
                let mut request = peer.read().await;
                if index == 1 {
                    assert!(request.attrs["id"].starts_with("3EB0"));
                    request.attrs.insert("id".into(), "STANZA-ID".into());
                }
                assert_eq!(
                    binary::encode(&request).unwrap(),
                    hex(case["wire"].as_str().unwrap())
                );
            }
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        for (index, case) in inputs.iter().enumerate() {
            let message = baileys_rs::proto::Message::decode(
                hex(case["message"].as_str().unwrap()).as_slice(),
            )
            .unwrap();
            let options = baileys_rs::relay::StanzaOptions {
                additional_attributes: serde_json::from_value(case["attrs"].clone()).unwrap(),
                additional_nodes: vec![BinaryNode::new("ignored-extra")],
                ..Default::default()
            };
            let id = socket
                .relay_newsletter(
                    "123@newsletter",
                    &message,
                    (index == 0).then_some("STANZA-ID"),
                    &options,
                )
                .await
                .unwrap();
            if index == 0 {
                assert_eq!(id, "STANZA-ID");
            } else {
                assert!(id.starts_with("3EB0"));
            }
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn usync_contact_lid_and_session_establishment_use_encrypted_queries() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, config) = listener().await;
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/usync.json")).unwrap();
        let response = binary::decode(&hex(fixture["response"].as_str().unwrap())).unwrap();
        let bundles = binary::decode(&hex(fixture["signal"]["bundles"].as_str().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            let contact = peer.read().await;
            let usync = contact.child("usync").unwrap();
            assert_eq!(contact.attrs["xmlns"], "usync");
            assert_ne!(contact.attrs["id"], usync.attrs["sid"]);
            assert!(usync.child("query").unwrap().child("contact").is_some());
            let mut result = response.clone();
            result
                .attrs
                .insert("id".into(), contact.attrs["id"].clone());
            peer.send(result).await;
            let lid = peer.read().await;
            assert_eq!(lid.child("usync").unwrap().attrs["context"], "background");
            assert_eq!(
                lid.child("usync")
                    .unwrap()
                    .child("list")
                    .unwrap()
                    .all_children()
                    .len(),
                1
            );
            let mut result = response;
            result.attrs.insert("id".into(), lid.attrs["id"].clone());
            peer.send(result).await;
            let query = peer.read().await;
            assert_eq!(query.attrs["xmlns"], "encrypt");
            assert_eq!(
                query.child("key").unwrap().all_children()[0].attrs["jid"],
                "200:1@s.whatsapp.net"
            );
            let mut result = bundles;
            result.attrs.insert("id".into(), query.attrs["id"].clone());
            peer.send(result).await;
            peer.closed().await;
        });
        let (socket, _) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        assert_eq!(
            socket
                .on_whatsapp(&["+100".into(), "900@lid".into()])
                .await
                .unwrap(),
            [("100@s.whatsapp.net".into(), true)]
        );
        let mappings = socket
            .fetch_lid_mappings(&["100@s.whatsapp.net".into(), "900@lid".into()])
            .await
            .unwrap();
        assert_eq!(mappings.len(), 1);
        assert_eq!(mappings[0].lid, "900@lid");
        let repository = baileys_rs::signal::direct::Repository::new(store);
        assert_eq!(
            socket
                .establish_sessions(&["200:1@s.whatsapp.net".into()], repository.clone())
                .await
                .unwrap(),
            1
        );
        assert!(repository.validate_session("200:1@s.whatsapp.net").unwrap());
        assert_eq!(
            repository
                .session_info("200:1@s.whatsapp.net")
                .unwrap()
                .unwrap()
                .1,
            11
        );
        assert_eq!(socket.establish_sessions(&[], repository).await.unwrap(), 0);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.2 (#3104): requesting a pairing code already sets `me`, so a
/// reconnect before the account is linked registers again; every linked
/// session logs in.
#[tokio::test]
async fn an_interrupted_phone_pairing_registers_again() {
    use baileys_rs::auth::{ProtocolAddress, SignalIdentity};
    timeout(Duration::from_secs(10), async {
        let linked = {
            let temp = tempfile::tempdir().unwrap();
            store(&temp, true).load_credentials().unwrap()
        };
        let me = |id: &str| {
            Some(Contact {
                id: id.into(),
                name: Some("Test".into()),
                ..Default::default()
            })
        };
        let with = |mut creds: Credentials, change: &dyn Fn(&mut Credentials)| {
            change(&mut creds);
            creds
        };
        let pending = |change: &dyn Fn(&mut Credentials)| {
            with(credentials(), &|creds| {
                creds.me = me("15550000001@s.whatsapp.net");
                creds.pairing_code = Some("ABCD1234".into());
                change(creds);
            })
        };
        let cases = [
            ("no account", credentials(), true),
            ("requested code", pending(&|_| {}), true),
            (
                "waiting for pair-success",
                pending(&|c| c.registered = true),
                true,
            ),
            (
                "no identities",
                pending(&|c| c.signal_identities = Some(vec![])),
                true,
            ),
            (
                "QR session",
                with(credentials(), &|c| {
                    c.me = me("15550000001:1@s.whatsapp.net")
                }),
                false,
            ),
            (
                "signed account",
                pending(&|c| c.account = Some(Default::default())),
                false,
            ),
            (
                "saved signal identity",
                pending(&|c| {
                    c.signal_identities = Some(vec![SignalIdentity {
                        identifier: ProtocolAddress {
                            name: "15550000001".into(),
                            device_id: 1,
                        },
                        identifier_key: vec![5; 33],
                    }])
                }),
                false,
            ),
            ("linked by QR", linked.clone(), false),
            (
                "linked by code",
                with(linked, &|c| {
                    c.pairing_code = Some("ABCD1234".into());
                    c.registered = true;
                }),
                false,
            ),
        ];
        for (label, creds, registers) in cases {
            let store = SqliteAuthStore::in_memory().unwrap();
            store.save_credentials(&creds).unwrap();
            let (listener, config) = listener().await;
            let server = tokio::spawn(async move {
                Peer::accept(listener.accept().await.unwrap().0)
                    .await
                    .payload
            });
            let socket = Socket::connect(config, store).await;
            let payload = server.await.unwrap();
            assert_eq!(payload.device_pairing_data.is_some(), registers, "{label}");
            assert_eq!(payload.username.is_none(), registers, "{label}");
            drop(socket);
        }
    })
    .await
    .unwrap();
}

/// Upstream 7.2.3 (#3146): a ping must be answered within the interval plus 5 s,
/// even while other frames keep arriving, and one is sent every interval.
#[tokio::test]
async fn an_unanswered_ping_closes_the_connection_while_other_frames_arrive() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, true);
        let (listener, mut config) = listener().await;
        config.keep_alive_interval = Duration::from_millis(100);
        let counted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pings = counted.clone();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            let mut filler = 0;
            loop {
                match timeout(Duration::from_millis(40), peer.read()).await {
                    Ok(node) if node.child("ping").is_some() => {
                        pings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    Ok(_) => {}
                    Err(_) => {
                        filler += 1;
                        let result = BinaryNode::new("iq")
                            .attr("id", format!("filler-{filler}"))
                            .attr("type", "result");
                        let send = timeout(Duration::from_millis(200), peer.send(result));
                        if send.await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
        let started = tokio::time::Instant::now();
        let (_socket, mut events) = Socket::connect(config, store).await.unwrap();
        timeout(Duration::from_secs(8), async {
            loop {
                if let Event::Connection(ConnectionState::Closed {
                    code,
                    message,
                    initiated_by: None,
                }) = events.recv().await.unwrap()
                {
                    assert_eq!((code, message.as_str()), (408, "Connection was lost"));
                    break;
                }
            }
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_secs(5), "{elapsed:?}");
        // A ping every interval, not one at a time.
        assert!(counted.load(std::sync::atomic::Ordering::SeqCst) > 10);
        server.abort();
    })
    .await
    .unwrap();
}
