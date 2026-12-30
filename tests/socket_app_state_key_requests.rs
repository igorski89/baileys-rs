//! Upstream master #3289: a collection blocked on a missing app-state key
//! asks the phone for it, once per connection, and a key share keeps the
//! newest key active and skips keys sent without data.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
#[allow(dead_code)]
#[path = "support/receipt_helpers.rs"]
mod support;
use baileys_rs::{
    app_state,
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    jid, messages, proto,
    signal::direct,
    socket::{Config, Event, Socket},
};
use base64::{Engine, engine::general_purpose::STANDARD};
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
fn config(listener: &TcpListener) -> Config {
    Config {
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
    }
}
fn patch() -> Vec<u8> {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/app_state_codec.json")).unwrap();
    let input = fixture["batches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["variant"] == "good" && c["validate"] == true && c["minimum"].is_null())
        .unwrap()["input"][0]
        .as_str()
        .unwrap()
        .to_owned();
    hex(&input)
}
fn page(request: &BinaryNode) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("id", &request.attrs["id"])
        .attr("type", "result")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("sync").with_content(NodeContent::Children(vec![
                BinaryNode::new("collection")
                    .attr("name", "regular")
                    .attr("has_more_patches", "false")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("patch").with_content(NodeContent::Bytes(patch())),
                    ])),
            ])),
        ]))
}
fn decrypt(phone: &direct::Repository, me: &str, stanza: &BinaryNode) -> proto::Message {
    let enc = stanza.child("enc").unwrap();
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(ciphertext)) = &enc.content else {
        panic!("missing cipher bytes")
    };
    let bytes = phone.decrypt(me, kind, ciphertext).unwrap();
    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap()
}

/// The key `regular` is blocked on (`AQID`) is asked of our phone as an
/// `APP_STATE_SYNC_KEY_REQUEST` peer message with `push_priority="high"`;
/// blocking on it again on the same connection asks nothing more.
#[tokio::test]
async fn a_blocked_collection_asks_the_phone_for_its_key_once() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let me = store
            .load_credentials()
            .unwrap()
            .me_id()
            .unwrap()
            .to_owned();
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
        let config = config(&listener);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let mut requests = 0;
            let mut probes = 0;
            loop {
                let stanza = peer.read().await;
                match stanza.tag.as_str() {
                    "iq" if stanza.attrs["xmlns"] == "w:sync:app:state" => {
                        peer.send(page(&stanza)).await;
                    }
                    "iq" if stanza.attrs["xmlns"] == "probe" => {
                        peer.result(&stanza).await;
                        probes += 1;
                        if probes == 2 {
                            break;
                        }
                    }
                    "message" => {
                        requests += 1;
                        assert_eq!(stanza.attrs["to"], own.to_string());
                        assert_eq!(stanza.attrs["category"], "peer");
                        assert_eq!(stanza.attrs["push_priority"], "high");
                        assert!(
                            stanza
                                .children("meta")
                                .any(|m| m.attrs["appdata"] == "default")
                        );
                        let protocol = decrypt(&phone, &me, &stanza).protocol_message.unwrap();
                        assert_eq!(
                            protocol.r#type,
                            Some(
                                proto::message::protocol_message::Type::AppStateSyncKeyRequest
                                    as i32
                            )
                        );
                        let ids: Vec<_> = protocol
                            .app_state_sync_key_request
                            .unwrap()
                            .key_ids
                            .into_iter()
                            .map(|id| id.key_id.unwrap())
                            .collect();
                        assert_eq!(ids, [vec![1, 2, 3]]);
                        peer.send(
                            BinaryNode::new("ack")
                                .attr("class", "message")
                                .attr("id", &stanza.attrs["id"]),
                        )
                        .await;
                    }
                    other => panic!("unexpected {other}: {stanza:?}"),
                }
            }
            assert_eq!(requests, 1);
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let probe = || async {
            socket
                .query(
                    BinaryNode::new("iq")
                        .attr("type", "get")
                        .attr("xmlns", "probe"),
                    None,
                )
                .await
                .unwrap()
        };
        let blocked = socket.sync_app_state(&["regular".into()]).await.unwrap();
        assert_eq!(blocked.blocked, ["regular"]);
        // The request is sent on its own task.
        tokio::time::sleep(Duration::from_millis(300)).await;
        probe().await;
        let again = socket.sync_app_state(&["regular".into()]).await.unwrap();
        assert_eq!(again.blocked, ["regular"]);
        tokio::time::sleep(Duration::from_millis(300)).await;
        probe().await;
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

fn key_id(device: u16, epoch: u32) -> Vec<u8> {
    let mut id = device.to_be_bytes().to_vec();
    id.extend(epoch.to_be_bytes());
    id
}

/// Upstream's table (process-message.protocol-guard.test.ts): the newest key
/// by epoch is kept active, the lower device on a tie, an older one shared
/// again doesn't replace it, and a key without data is skipped; a share of
/// only such keys changes nothing.
#[tokio::test]
async fn a_key_share_keeps_the_newest_key_and_skips_keys_without_data() {
    timeout(Duration::from_secs(10), async {
        let store = SqliteAuthStore::in_memory().unwrap();
        let active = STANDARD.encode(key_id(0, 5));
        let mut creds = store.load_credentials().unwrap();
        creds.me = Some(Contact {
            id: "100@s.whatsapp.net".into(),
            ..Default::default()
        });
        creds.my_app_state_key_id = Some(active.clone());
        store.save_credentials(&creds).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = config(&listener);
        let key = |id: Vec<u8>, data: bool| proto::message::AppStateSyncKey {
            key_id: Some(proto::message::AppStateSyncKeyId { key_id: Some(id) }),
            key_data: data.then(|| proto::message::AppStateSyncKeyData {
                key_data: Some(vec![1; 32]),
                ..Default::default()
            }),
        };
        let shares = vec![
            vec![key(key_id(0, 3), true), key(key_id(0, 9), false)],
            vec![key(key_id(1, 6), true), key(key_id(0, 6), true)],
            vec![key(key_id(0, 10), false)],
        ];
        let (next, mut step) = tokio::sync::mpsc::channel::<()>(1);
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            for (n, keys) in shares.into_iter().enumerate() {
                let message = proto::Message {
                    protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                        r#type: Some(
                            proto::message::protocol_message::Type::AppStateSyncKeyShare as i32,
                        ),
                        app_state_sync_key_share: Some(proto::message::AppStateSyncKeyShare {
                            keys,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                peer.send(
                    BinaryNode::new("message")
                        .attr("id", format!("share-{n}"))
                        .attr("from", "100@s.whatsapp.net")
                        .attr("t", "1700000000")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("plaintext")
                                .with_content(NodeContent::Bytes(message.encode_to_vec())),
                        ])),
                )
                .await;
                step.recv().await.unwrap();
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        let stored = || {
            store
                .get(
                    KeyCategory::AppStateSyncKey,
                    &[
                        key_id(0, 3),
                        key_id(0, 9),
                        key_id(1, 6),
                        key_id(0, 6),
                        key_id(0, 10),
                    ]
                    .map(|id| STANDARD.encode(id)),
                )
                .unwrap()
                .into_keys()
                .collect::<std::collections::BTreeSet<_>>()
        };
        let mut updates = vec![];
        for n in 0..3 {
            if n < 2 {
                loop {
                    if let Event::CredentialsUpdated = events.recv().await.unwrap() {
                        break;
                    }
                }
                updates.push(
                    store
                        .load_credentials()
                        .unwrap()
                        .my_app_state_key_id
                        .clone(),
                );
            } else {
                // Nothing to wait for: give the stanza time to be handled.
                tokio::time::sleep(Duration::from_millis(500)).await;
                while let Ok(event) = events.try_recv() {
                    assert!(!matches!(event, Event::CredentialsUpdated), "{event:?}");
                }
            }
            next.send(()).await.unwrap();
        }
        assert_eq!(updates, [Some(active), Some(STANDARD.encode(key_id(0, 6)))]);
        assert_eq!(
            stored(),
            [key_id(0, 3), key_id(1, 6), key_id(0, 6)]
                .map(|id| STANDARD.encode(id))
                .into_iter()
                .collect()
        );
        // On an epoch tie the lower device stays.
        assert_eq!(
            app_state::newest_sync_key_id(
                Some(&STANDARD.encode(key_id(0, 6))),
                &[STANDARD.encode(key_id(1, 6))]
            ),
            Some(STANDARD.encode(key_id(0, 6)))
        );
        assert_eq!(
            app_state::newest_sync_key_id(None, &["bad".into()]).as_deref(),
            Some("bad")
        );
        assert_eq!(
            app_state::newest_sync_key_id(Some("bad"), &[STANDARD.encode(key_id(0, 1))]),
            Some(STANDARD.encode(key_id(0, 1)))
        );
        assert_eq!(
            app_state::newest_sync_key_id(Some(&STANDARD.encode(key_id(0, 9))), &["bad".into()])
                .as_deref(),
            Some("bad")
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
