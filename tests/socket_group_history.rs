//! Received group history bundles on the socket (upstream 7.3.1's
//! `importGroupHistoryBundle` and `maybeAutoImportGroupHistory`, #3033):
//! the bundle downloaded from a local media server, imported on demand or
//! after its upsert, and the flag-off behaviour of before.
#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    media::{Keys, MediaType, encrypt_stream},
    messages::secrets::Store,
    proto,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use serde_json::json;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::io::Write as _;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};

const ME: &str = "15550001111:7@s.whatsapp.net";
const ME_LID: &str = "987654321:7@lid";
const GROUP: &str = "120363000000000001@g.us";
const SENDER: &str = "15550002222@s.whatsapp.net";
const OTHER: &str = "15550003333@s.whatsapp.net";
const MEDIA_KEY: [u8; 32] = [7; 32];
const SECRET: [u8; 32] = [9; 32];

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
fn account() -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: ME.into(),
        lid: Some(ME_LID.into()),
        ..Default::default()
    });
    store.save_credentials(&creds).unwrap();
    store
}
fn varint(mut v: usize, out: &mut Vec<u8>) {
    while v > 0x7f {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
/// A `GroupHistory` of these messages (field 1 each), zlib-compressed.
fn compressed(messages: &[proto::WebMessageInfo]) -> Vec<u8> {
    let mut plain = vec![];
    for message in messages {
        let bytes = message.encode_to_vec();
        plain.push(0x0a);
        varint(bytes.len(), &mut plain);
        plain.extend(bytes);
    }
    let mut encoder = flate2::write::ZlibEncoder::new(vec![], flate2::Compression::default());
    encoder.write_all(&plain).unwrap();
    encoder.finish().unwrap()
}
fn history(now: u64) -> Vec<proto::WebMessageInfo> {
    vec![
        proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some(GROUP.into()),
                id: Some("A".into()),
                participant: Some(OTHER.into()),
                ..Default::default()
            }),
            message_timestamp: Some(now - 100),
            message: Some(proto::Message {
                conversation: Some("first".into()),
                message_context_info: Some(proto::MessageContextInfo {
                    message_secret: Some(SECRET.to_vec()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some(GROUP.into()),
                id: Some("B".into()),
                from_me: Some(true),
                ..Default::default()
            }),
            message_timestamp: Some(now - 50),
            message: Some(proto::Message {
                conversation: Some("second".into()),
                ..Default::default()
            }),
            ..Default::default()
        },
    ]
}
/// The encrypted download, and the bundle that points at it.
fn bundle(
    compressed: &[u8],
    receivers: &[&str],
) -> (Vec<u8>, proto::message::MessageHistoryBundle) {
    let keys = Keys::derive(&MEDIA_KEY, MediaType::GroupHistory).unwrap();
    let mut encrypted = vec![];
    let metadata = encrypt_stream(compressed, &mut encrypted, &keys, None).unwrap();
    let bundle = proto::message::MessageHistoryBundle {
        mimetype: Some("application/protobuf".into()),
        file_sha256: Some(metadata.file_sha256.to_vec()),
        media_key: Some(MEDIA_KEY.to_vec()),
        file_enc_sha256: Some(metadata.file_enc_sha256.to_vec()),
        direct_path: Some("/v/t62.group-history/bundle".into()),
        message_history_metadata: Some(proto::message::MessageHistoryMetadata {
            history_receivers: receivers.iter().map(|r| r.to_string()).collect(),
            oldest_message_timestamp: Some(1),
            message_count: Some(2),
            ..Default::default()
        }),
        ..Default::default()
    };
    (encrypted, bundle)
}
fn bundle_message(
    bundle: proto::message::MessageHistoryBundle,
    timestamp: u64,
) -> proto::WebMessageInfo {
    proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some(GROUP.into()),
            from_me: Some(false),
            id: Some("BUNDLE".into()),
            participant: Some(SENDER.into()),
        }),
        message_timestamp: Some(timestamp),
        message: Some(proto::Message {
            message_history_bundle: Some(Box::new(bundle)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A TLS media server answering each connection with the next body; the
/// request paths go to the returned receiver.
async fn media_server(
    bodies: Vec<Vec<u8>>,
) -> (std::net::SocketAddr, mpsc::UnboundedReceiver<String>) {
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{
            self,
            pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
        },
    };
    let tls = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![CertificateDer::from(
            include_bytes!("fixtures/media-test-tls-cert.der").to_vec(),
        )],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            include_bytes!("fixtures/media-test-tls-key.der").to_vec(),
        )),
    )
    .unwrap();
    let acceptor = TlsAcceptor::from(std::sync::Arc::new(tls));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (paths, received) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        for body in bodies {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = acceptor.accept(socket).await.unwrap();
            let mut header = vec![];
            while !header.ends_with(b"\r\n\r\n") {
                header.push(socket.read_u8().await.unwrap());
            }
            let header = String::from_utf8(header).unwrap();
            let _ = paths.send(header.split(' ').nth(1).unwrap().to_owned());
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            if socket.write_all(head.as_bytes()).await.is_ok() {
                let _ = socket.write_all(&body).await;
                let _ = socket.shutdown().await;
            }
        }
    });
    (addr, received)
}

struct Rig {
    socket: Socket,
    events: tokio::sync::broadcast::Receiver<Event>,
    sent: mpsc::UnboundedReceiver<BinaryNode>,
    push: mpsc::UnboundedSender<BinaryNode>,
    auth: SqliteAuthStore,
    paths: mpsc::UnboundedReceiver<String>,
}
async fn connect(receive: bool, auto: bool, bodies: Vec<Vec<u8>>) -> Rig {
    connect_with(account(), receive, auto, bodies).await
}
/// A store paired from upstream's pairing fixture, which can send retry
/// receipts (it has the signed device identity they carry).
fn paired() -> SqliteAuthStore {
    let hex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };
    let store = SqliteAuthStore::in_memory().unwrap();
    let auth: serde_json::Value = serde_json::from_str(include_str!("fixtures/auth.json")).unwrap();
    let mut creds: Credentials = serde_json::from_value(auth["empty"].clone()).unwrap();
    let connection: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/connection.json")).unwrap();
    let node = baileys_rs::binary::decode(&hex(connection["pair"][0]["stanza"].as_str().unwrap()))
        .unwrap();
    baileys_rs::connection::configure_successful_pairing(&node, &creds)
        .unwrap()
        .apply(&mut creds);
    store.save_credentials(&creds).unwrap();
    store
}
async fn connect_with(
    auth: SqliteAuthStore,
    receive: bool,
    auto: bool,
    bodies: Vec<Vec<u8>>,
) -> Rig {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (media, paths) = media_server(bodies).await;
    // The bundle has no host: the default media host is resolved to the
    // local server, whose certificate names localhost.
    let client = || {
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .resolve("mmg.whatsapp.net", media)
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap()
    };
    let config = Config {
        fire_init_queries: false,
        announce_presence_on_connect: false,
        url: format!("ws://{}", listener.local_addr().unwrap()),
        noise: baileys_rs::noise::Config {
            certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
            ..Default::default()
        },
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(3),
        initialize_session: false,
        retry_request_delay: Duration::ZERO,
        media_http: Some(baileys_rs::media::HttpClient::with_clients(
            client(),
            client(),
        )),
        receive_group_history: receive,
        auto_import_group_history: auto,
        ..Default::default()
    };
    let (tx, sent) = mpsc::unbounded_channel();
    let (push, mut pushed) = mpsc::unbounded_channel::<BinaryNode>();
    tokio::spawn(async move {
        let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
        peer.send(BinaryNode::new("success").attr("lid", ME_LID))
            .await;
        loop {
            tokio::select! {
                node = peer.read() => {
                    if node.tag == "iq" {
                        peer.result(&node).await;
                    } else {
                        let _ = tx.send(node);
                    }
                }
                Some(node) = pushed.recv() => peer.send(node).await,
            }
        }
    });
    let (socket, events) = Socket::connect(config, auth.clone()).await.unwrap();
    socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
    Rig {
        socket,
        events,
        sent,
        push,
        auth,
        paths,
    }
}
impl Rig {
    async fn next_event(&mut self, wanted: fn(&Event) -> bool) -> Event {
        timeout(Duration::from_secs(5), async {
            loop {
                let event = self.events.recv().await.unwrap();
                if wanted(&event) {
                    return event;
                }
            }
        })
        .await
        .expect("the event")
    }
    async fn next_sent(&mut self, wanted: fn(&BinaryNode) -> bool) -> BinaryNode {
        timeout(Duration::from_secs(5), async {
            loop {
                let node = self.sent.recv().await.unwrap();
                if wanted(&node) {
                    return node;
                }
            }
        })
        .await
        .expect("a node from the socket")
    }
    fn history_sets(&mut self) -> usize {
        let mut count = 0;
        while let Ok(event) = self.events.try_recv() {
            count += usize::from(matches!(event, Event::MessagingHistorySet(_)));
        }
        count
    }
}
fn status(error: baileys_rs::socket::Error) -> (Option<u16>, String) {
    (error.status_code(), error.to_string())
}

#[tokio::test]
async fn an_imported_bundle_is_downloaded_processed_emitted_and_its_secrets_kept() {
    let now = now();
    let (encrypted, bundle) = bundle(&compressed(&history(now)), &["987654321@lid"]);
    let mut rig = connect(false, false, vec![encrypted]).await;
    let message = bundle_message(bundle, now - 60);
    let messages = rig
        .socket
        .import_group_history_bundle(&message)
        .await
        .unwrap();
    assert_eq!(
        rig.paths.recv().await.unwrap(),
        "/v/t62.group-history/bundle"
    );
    // newest first; the bundle sender's own message is theirs, not ours
    let keys: Vec<_> = messages.iter().map(|m| m.key.clone().unwrap()).collect();
    assert_eq!(
        keys.iter()
            .map(|k| (
                k.id.as_deref().unwrap(),
                k.participant.as_deref().unwrap(),
                k.from_me
            ))
            .collect::<Vec<_>>(),
        [("B", SENDER, Some(false)), ("A", OTHER, Some(false))]
    );
    let Event::MessagingHistorySet(set) = rig
        .next_event(|e| matches!(e, Event::MessagingHistorySet(_)))
        .await
    else {
        unreachable!()
    };
    assert!(set.group_history);
    assert_eq!(set.data.messages, messages);
    let event = Event::MessagingHistorySet(set);
    let upstream = event.upstream().unwrap();
    let value = &upstream[0].1;
    assert_eq!(upstream[0].0, "messaging-history.set");
    assert_eq!(
        value.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["chats", "contacts", "messages"]
    );
    assert_eq!(value["chats"], json!([]));
    assert_eq!(
        value["messages"][1]["groupHistoryIndividualMessageInfo"],
        json!({"bundleMessageKey": {"remoteJid": GROUP, "fromMe": false, "id": "BUNDLE",
            "participant": SENDER}, "editedAfterReceivedAsHistory": false})
    );
    assert_eq!(value["messages"][1]["status"], json!("READ"));
    // imported messages skip the receive path, so their secrets are kept here
    let parent = Store::new(rig.auth.clone())
        .get(&keys[1], Some(ME), now)
        .expect("the imported message's secret");
    assert_eq!(parent.message_secret.as_slice(), SECRET);
}

#[tokio::test]
async fn bundles_that_cannot_be_imported_fail_with_upstreams_statuses() {
    let now = now();
    let history = compressed(&history(now));
    let (encrypted, good) = bundle(&history, &["15550001111@s.whatsapp.net"]);
    let mut huge = vec![0u8; 16 * 1024 * 1024 + 64 * 1024];
    huge.extend([0; 10]);
    let mut rig = connect(false, false, vec![encrypted.clone(), huge]).await;
    let import = |message: proto::WebMessageInfo| {
        let socket = rig.socket.clone();
        async move {
            status(
                socket
                    .import_group_history_bundle(&message)
                    .await
                    .unwrap_err(),
            )
        }
    };
    let bad = |message: &str| (Some(400), message.to_owned());
    assert_eq!(
        import(proto::WebMessageInfo {
            message: Some(proto::Message {
                conversation: Some("x".into()),
                ..Default::default()
            }),
            ..bundle_message(good.clone(), now)
        })
        .await,
        bad("message is not a group history bundle")
    );
    let mut from_me = bundle_message(good.clone(), now);
    from_me.key.as_mut().unwrap().from_me = Some(true);
    let only_others = bad("only bundles received from others in a group can be imported");
    assert_eq!(import(from_me).await, only_others);
    let mut direct = bundle_message(good.clone(), now);
    direct.key.as_mut().unwrap().remote_jid = Some(SENDER.into());
    assert_eq!(import(direct).await, only_others);
    // GHSA-jh5r: our LID's digits as a phone number are someone else
    let (_, not_mine) = bundle(&history, &["987654321@s.whatsapp.net"]);
    assert_eq!(
        import(bundle_message(not_mine, now)).await,
        (Some(403), "this bundle is not addressed to me".into())
    );
    let expired = (Some(410), "group history bundle expired".to_owned());
    assert_eq!(
        import(bundle_message(good.clone(), now - 14 * 24 * 3600 - 5)).await,
        expired
    );
    let mut no_time = bundle_message(good.clone(), now);
    no_time.message_timestamp = None;
    assert_eq!(import(no_time).await, expired);
    let mut wrong = good.clone();
    wrong.mimetype = Some("application/zlib".into());
    assert_eq!(
        import(bundle_message(wrong, now)).await,
        bad("invalid message history bundle: mimetype")
    );
    // the download decrypts, but is not the compressed bundle
    let mut mismatch = good.clone();
    mismatch.file_sha256 = Some(vec![0; 32]);
    assert_eq!(
        import(bundle_message(mismatch, now)).await,
        bad("group history bundle fileSha256 mismatch")
    );
    assert_eq!(
        import(bundle_message(good, now)).await,
        (
            Some(413),
            "group history bundle exceeds the download size limit".into()
        )
    );
    assert_eq!(
        rig.paths.recv().await.unwrap(),
        "/v/t62.group-history/bundle"
    );
    assert_eq!(rig.history_sets(), 0);
}

/// The bundle as a group stanza: its content in `<plaintext>` (no Signal
/// session needed), beside the empty group history `<enc>`.
fn stanza(bundle: &proto::WebMessageInfo, empty_enc: Option<Vec<u8>>, now: u64) -> BinaryNode {
    let mut node = BinaryNode::new("message")
        .attr("from", GROUP)
        .attr("participant", SENDER)
        .attr("id", "BUNDLE")
        .attr("t", now.to_string())
        .attr("type", "media")
        .with_content(NodeContent::Children(vec![]));
    let mut children = vec![
        BinaryNode::new("plaintext").with_content(NodeContent::Bytes(
            bundle.message.as_ref().unwrap().encode_to_vec(),
        )),
    ];
    let enc = BinaryNode::new("enc")
        .attr("v", "2")
        .attr("type", "skmsg")
        .attr("mediatype", "group_history");
    children.push(match empty_enc {
        Some(bytes) => enc.with_content(NodeContent::Bytes(bytes)),
        None => enc,
    });
    node.content = Some(NodeContent::Children(children));
    node
}

#[tokio::test]
async fn a_received_bundle_is_upserted_and_imported_once_with_the_flags() {
    let now = now();
    let (encrypted, bundle) = bundle(&compressed(&history(now)), &[ME]);
    // a second import would find the bundle too
    let mut rig = connect(true, true, vec![encrypted.clone(), encrypted]).await;
    let message = bundle_message(bundle, now);
    rig.push.send(stanza(&message, Some(vec![]), now)).unwrap();
    let Event::MessagesUpserted(upsert) = rig
        .next_event(|e| matches!(e, Event::MessagesUpserted(_)))
        .await
    else {
        unreachable!()
    };
    let upserted = &upsert.messages[0];
    assert_eq!(upserted.message_stub_type, None);
    assert!(
        upserted
            .message
            .as_ref()
            .unwrap()
            .message_history_bundle
            .is_some()
    );
    let Event::MessagingHistorySet(set) = rig
        .next_event(|e| matches!(e, Event::MessagingHistorySet(_)))
        .await
    else {
        unreachable!()
    };
    assert!(set.group_history);
    assert_eq!(set.data.messages.len(), 2);
    let receipt = rig.next_sent(|n| n.tag == "receipt").await;
    assert_ne!(receipt.attrs.get("type").map(String::as_str), Some("retry"));
    // a redelivery is answered, but neither upserted (upstream #3116) nor
    // imported again
    rig.push.send(stanza(&message, Some(vec![]), now)).unwrap();
    let receipt = rig.next_sent(|n| n.tag == "receipt").await;
    assert_ne!(receipt.attrs.get("type").map(String::as_str), Some("retry"));
    tokio::time::sleep(Duration::from_millis(300)).await;
    while let Ok(event) = rig.events.try_recv() {
        assert!(!matches!(event, Event::MessagesUpserted(_)), "{event:?}");
    }
    assert_eq!(rig.history_sets(), 0);
}

#[tokio::test]
async fn without_auto_import_a_received_bundle_is_only_upserted() {
    let now = now();
    let (encrypted, bundle) = bundle(&compressed(&history(now)), &[ME]);
    let mut rig = connect(true, false, vec![encrypted]).await;
    let message = bundle_message(bundle, now);
    rig.push.send(stanza(&message, Some(vec![]), now)).unwrap();
    let Event::MessagesUpserted(upsert) = rig
        .next_event(|e| matches!(e, Event::MessagesUpserted(_)))
        .await
    else {
        unreachable!()
    };
    assert!(
        upsert.messages[0]
            .message
            .as_ref()
            .unwrap()
            .message_history_bundle
            .is_some()
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.history_sets(), 0);
    // the upserted bundle imports on demand
    let messages = rig
        .socket
        .import_group_history_bundle(&upsert.messages[0])
        .await
        .unwrap();
    assert_eq!(messages.len(), 2);
}

#[tokio::test]
async fn with_the_flags_off_the_empty_enc_fails_as_before() {
    let now = now();
    let (encrypted, bundle) = bundle(&compressed(&history(now)), &[ME]);
    let mut rig = connect_with(paired(), false, false, vec![encrypted]).await;
    let message = bundle_message(bundle, now);
    rig.push.send(stanza(&message, Some(vec![]), now)).unwrap();
    let Event::MessagesUpserted(upsert) = rig
        .next_event(|e| matches!(e, Event::MessagesUpserted(_)))
        .await
    else {
        unreachable!()
    };
    // the stub keeps what did decrypt: the bundle, as upstream keeps it
    assert_eq!(
        upsert.messages[0].message_stub_type,
        Some(proto::web_message_info::StubType::Ciphertext as i32)
    );
    assert!(
        upsert.messages[0]
            .message
            .as_ref()
            .unwrap()
            .message_history_bundle
            .is_some()
    );
    // answered with a retry receipt, as any skmsg that fails to decrypt
    let receipt = rig.next_sent(|n| n.tag == "receipt").await;
    assert_eq!(receipt.attrs.get("type").map(String::as_str), Some("retry"));
    assert_eq!(
        upsert.messages[0].message_stub_parameters,
        ["invalid Signal message or record"]
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.history_sets(), 0);
    assert!(rig.paths.try_recv().is_err());
}

#[tokio::test]
async fn only_an_empty_group_history_enc_is_skipped() {
    let now = now();
    let (_, bundle) = bundle(&compressed(&history(now)), &[ME]);
    let mut rig = connect(true, false, vec![]).await;
    rig.push
        .send(stanza(
            &bundle_message(bundle, now),
            Some(vec![1, 2, 3]),
            now,
        ))
        .unwrap();
    let Event::MessagesUpserted(upsert) = rig
        .next_event(|e| matches!(e, Event::MessagesUpserted(_)))
        .await
    else {
        unreachable!()
    };
    assert_eq!(
        upsert.messages[0].message_stub_type,
        Some(proto::web_message_info::StubType::Ciphertext as i32)
    );
}

#[tokio::test]
async fn an_enc_without_content_was_never_decrypted() {
    // `<enc/>` with no content at all is skipped with the flags off too, as
    // upstream skips content that is no Uint8Array.
    let now = now();
    let (_, bundle) = bundle(&compressed(&history(now)), &[ME]);
    let mut rig = connect(false, false, vec![]).await;
    rig.push
        .send(stanza(&bundle_message(bundle, now), None, now))
        .unwrap();
    let Event::MessagesUpserted(upsert) = rig
        .next_event(|e| matches!(e, Event::MessagesUpserted(_)))
        .await
    else {
        unreachable!()
    };
    assert_eq!(upsert.messages[0].message_stub_type, None);
}

#[tokio::test]
async fn receiving_advertises_group_history_when_pairing() {
    // upstream always sends true (c4c8c2cd); here only with the flag, and a
    // caller's own history sync config is sent as given
    for (receive, custom, expected) in [
        (false, false, Some(false)),
        (true, false, Some(true)),
        (true, true, Some(false)),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = Config {
            fire_init_queries: false,
            url: format!("ws://{}", listener.local_addr().unwrap()),
            noise: baileys_rs::noise::Config {
                certificate_public_key: KeyPair::from_private(ROOT_PRIVATE).public,
                ..Default::default()
            },
            initialize_session: false,
            receive_group_history: receive,
            ..Default::default()
        };
        if custom {
            config.payload.history_sync_config =
                Some(baileys_rs::connection::upstream_history_sync_config());
        }
        let server = tokio::spawn(async move {
            Peer::accept(listener.accept().await.unwrap().0)
                .await
                .payload
        });
        let (socket, _events) = Socket::connect(config, SqliteAuthStore::in_memory().unwrap())
            .await
            .unwrap();
        let payload = server.await.unwrap();
        let props = proto::DeviceProps::decode(
            payload
                .device_pairing_data
                .unwrap()
                .device_props
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        assert_eq!(
            props.history_sync_config.unwrap().support_group_history,
            expected,
            "{receive} {custom}"
        );
        let _ = socket.close().await;
    }
}

fn share_mode_notification(data: serde_json::Value) -> BinaryNode {
    BinaryNode::new("notification")
        .attr("from", "s.whatsapp.net")
        .attr("type", "mex")
        .attr("id", "n-share")
        .attr("t", "1700000000")
        .with_content(NodeContent::Children(vec![
            BinaryNode::new("update")
                .attr(
                    "op_name",
                    "NotificationGroupMemberShareGroupHistoryModePropertyUpdate",
                )
                .with_content(NodeContent::Bytes(
                    json!({ "data": data }).to_string().into_bytes(),
                )),
        ]))
}
fn share_mode_payload(id: serde_json::Value, mode: serde_json::Value) -> serde_json::Value {
    json!({"xwa2_notify_group_on_prop_change": {
        "id": id, "update_time": "1700000000",
        "properties": {"member_share_group_history_mode": mode},
        "updated_by": {"id": "55555@lid", "pn": OTHER, "notify_name": "Other"},
    }})
}

#[tokio::test]
async fn a_changed_history_sharing_mode_is_a_groups_update_with_the_flag() {
    let mut rig = connect(true, false, vec![]).await;
    let notify = |data| {
        let socket = rig.socket.clone();
        async move {
            socket.buffer_events();
            socket
                .handle_notification(&share_mode_notification(data))
                .await
                .unwrap();
            socket.flush_events().unwrap();
        }
    };
    notify(share_mode_payload(json!(GROUP), json!("ALL_MEMBER_SHARE"))).await;
    // anything else is admin_share; the group id is normalised
    notify(share_mode_payload(
        json!("120363000000000001:3@g.us"),
        json!("SOMETHING_ELSE"),
    ))
    .await;
    // no group, no mode, a mode that is not a string: nothing
    notify(share_mode_payload(json!(SENDER), json!("ALL_MEMBER_SHARE"))).await;
    notify(share_mode_payload(json!(GROUP), json!(""))).await;
    notify(share_mode_payload(json!(GROUP), json!(1))).await;
    notify(share_mode_payload(json!(5), json!("ALL_MEMBER_SHARE"))).await;
    let mut updates = vec![];
    while let Ok(event) = rig.events.try_recv() {
        if let Event::GroupEffects(_) = &event {
            for (name, value) in event.upstream().unwrap() {
                assert_eq!(name, "groups.update");
                updates.extend(value.as_array().unwrap().clone());
            }
        }
    }
    assert_eq!(
        json!(updates),
        json!([
            {"id": GROUP, "memberShareGroupHistoryMode": "all_member_share", "author": "55555@lid", "authorPn": OTHER},
            {"id": GROUP, "memberShareGroupHistoryMode": "admin_share", "author": "55555@lid", "authorPn": OTHER},
        ])
    );
    // without an author
    rig.socket.buffer_events();
    rig.socket
        .handle_notification(&share_mode_notification(
            json!({"xwa2_notify_group_on_prop_change": {
            "id": GROUP, "properties": {"member_share_group_history_mode": "ADMIN_SHARE"},
            "updated_by": {"id": "", "pn": 7}}}),
        ))
        .await
        .unwrap();
    rig.socket.flush_events().unwrap();
    let event = rig
        .next_event(|e| matches!(e, Event::GroupEffects(_)))
        .await;
    assert_eq!(
        event.upstream().unwrap()[0].1,
        json!([{"id": GROUP, "memberShareGroupHistoryMode": "admin_share"}])
    );
}

#[tokio::test]
async fn without_the_flag_a_changed_history_sharing_mode_is_not_emitted() {
    let mut rig = connect(false, true, vec![]).await;
    rig.socket.buffer_events();
    rig.socket
        .handle_notification(&share_mode_notification(share_mode_payload(
            json!(GROUP),
            json!("ALL_MEMBER_SHARE"),
        )))
        .await
        .unwrap();
    rig.socket.flush_events().unwrap();
    while let Ok(event) = rig.events.try_recv() {
        assert!(!matches!(event, Event::GroupEffects(_)), "{event:?}");
    }
}

#[test]
fn group_metadata_says_who_may_share_history() {
    use baileys_rs::groups::extract_group;
    let group = |mode: Option<&str>| {
        let mut children = vec![
            BinaryNode::new("member_add_mode")
                .with_content(NodeContent::Text("all_member_add".into())),
        ];
        if let Some(mode) = mode {
            children.push(
                BinaryNode::new("member_share_group_history_mode")
                    .with_content(NodeContent::Text(mode.into())),
            );
        }
        let node = BinaryNode::new("group")
            .attr("id", "120363000000000001")
            .attr("subject", "S")
            .attr("s_t", "1")
            .attr("creation", "1")
            .with_content(NodeContent::Children(children));
        serde_json::to_value(extract_group(&node).unwrap()).unwrap()
    };
    let value = group(Some("all_member_share"));
    assert_eq!(
        value["memberShareGroupHistoryMode"],
        json!("all_member_share")
    );
    let keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
    let at = |k: &str| keys.iter().position(|x| x == k).unwrap();
    assert_eq!(at("memberShareGroupHistoryMode"), at("memberAddMode") + 1);
    assert_eq!(at("participants"), at("memberShareGroupHistoryMode") + 1);
    assert!(group(None).get("memberShareGroupHistoryMode").is_none());
    assert!(group(Some("")).get("memberShareGroupHistoryMode").is_none());
}
