use baileys_rs::{auth::Contact, history::*, media, proto};
use prost::Message as _;
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    sync::Arc,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
fn fixtures() -> Value {
    serde_json::from_str(include_str!("fixtures/history.json")).unwrap()
}
#[test]
fn a_recent_conversations_answer_is_processed_like_on_demand_history() {
    let mut item = proto::HistorySync {
        sync_type: RECENT_CONVERSATIONS_ON_DEMAND,
        conversations: vec![proto::Conversation {
            id: "200@s.whatsapp.net".into(),
            messages: vec![proto::HistorySyncMsg {
                message: Some(proto::WebMessageInfo {
                    key: Some(proto::MessageKey {
                        id: Some("OLD".into()),
                        remote_jid: Some("200@s.whatsapp.net".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let result = process(&mut item).unwrap();
    assert_eq!(result.chats.len(), 1);
    assert_eq!(result.messages.len(), 1);
}
#[test]
fn history_privacy_tokens_match_original_snapshot_comparisons_and_index_order() {
    use baileys_rs::{
        auth::{KeyCategory, KeyMutation, KeyStore, KeyValue, SqliteAuthStore, TcToken},
        privacy,
        signal::mapping::{Mapping, Store},
    };
    for case in fixtures()["tokenCases"].as_array().unwrap() {
        let store = SqliteAuthStore::in_memory().unwrap();
        Store::new(store.clone())
            .store_mappings(&[Mapping {
                pn: "200@s.whatsapp.net".into(),
                lid: "201@lid".into(),
            }])
            .unwrap();
        for (id, v) in case["initial"].as_object().unwrap() {
            let mut v = v.clone();
            v["token"] = json!(unhex(v["token"].as_str().unwrap()));
            let entry: TcToken = serde_json::from_value(v).unwrap();
            store
                .set(&[KeyMutation::put(id, KeyValue::Tctoken(entry))])
                .unwrap();
        }
        let chats = case["chats"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| Chat {
                conversation: proto::Conversation::decode(unhex(c.as_str().unwrap()).as_slice())
                    .unwrap(),
                last_message_recv_timestamp: None,
                runtime_fields: Default::default(),
            })
            .collect::<Vec<_>>();
        privacy::Repository::new(store.clone())
            .store_from_history(&chats)
            .unwrap();
        let ids = case["expected"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let values = store.get(KeyCategory::Tctoken, &ids).unwrap();
        let mut output = json!({});
        for (id, value) in values {
            let KeyValue::Tctoken(entry) = value else {
                panic!()
            };
            let mut value = serde_json::to_value(&entry).unwrap();
            value["token"] = json!(
                entry
                    .token
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            );
            output[id] = value;
        }
        assert_eq!(
            output, case["expected"],
            "{} old={}",
            case["variant"], case["timestamp"]
        );
    }
}
#[test]
fn history_privacy_write_failure_is_suppressed_but_read_failure_propagates() {
    use baileys_rs::{
        auth::{KeyCategory, KeyStore, SqliteAuthStore},
        privacy,
    };
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(dir.path()).unwrap();
    let db = rusqlite::Connection::open(store.path().unwrap()).unwrap();
    db.execute_batch("CREATE TRIGGER reject_history_tokens BEFORE INSERT ON signal_keys WHEN NEW.category='tctoken' BEGIN SELECT RAISE(ABORT,'synthetic history token failure'); END;").unwrap();
    let chats = [Chat {
        conversation: proto::Conversation {
            id: "200@s.whatsapp.net".into(),
            tc_token: Some(vec![1]),
            tc_token_timestamp: Some(100),
            ..Default::default()
        },
        last_message_recv_timestamp: None,
        runtime_fields: Default::default(),
    }];
    let privacy = privacy::Repository::new(store.clone());
    assert!(privacy.store_from_history(&chats).unwrap().is_empty());
    assert!(
        store
            .get(
                KeyCategory::Tctoken,
                &["200@s.whatsapp.net".into(), "__index".into()]
            )
            .unwrap()
            .is_empty()
    );
    db.execute_batch("DROP TRIGGER reject_history_tokens;")
        .unwrap();
    db.execute(
        "INSERT INTO signal_keys(category,id,data) VALUES ('tctoken','200@s.whatsapp.net',?1)",
        [b"invalid-json".as_slice()],
    )
    .unwrap();
    assert!(privacy.store_from_history(&chats).is_err());
}
#[test]
fn extraction_message_previews_receipts_contacts_and_mutations_match_upstream() {
    for case in fixtures()["cases"].as_array().unwrap() {
        let mut input =
            proto::HistorySync::decode(unhex(case["input"].as_str().unwrap()).as_slice()).unwrap();
        let result = process(&mut input);
        assert_eq!(
            result.is_err(),
            case["error"].is_string(),
            "{}:{}",
            case["syncType"],
            case["variant"]
        );
        assert_eq!(
            input,
            proto::HistorySync::decode(unhex(case["mutated"].as_str().unwrap()).as_slice())
                .unwrap()
        );
        if let Ok(result) = result {
            let e = &case["expected"];
            let contacts: Vec<Contact> = serde_json::from_value(e["contacts"].clone()).unwrap();
            assert_eq!(result.contacts, contacts);
            assert_eq!(result.sync_type, e["syncType"].as_i64().unwrap() as i32);
            assert_eq!(result.progress, e["progress"].as_u64().map(|v| v as u32));
            assert_eq!(
                result.messages,
                e["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(
                        |v| proto::WebMessageInfo::decode(unhex(v.as_str().unwrap()).as_slice())
                            .unwrap()
                    )
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                serde_json::to_value(&result.lid_pn_mappings).unwrap(),
                e["mappings"]
            );
            assert_eq!(
                result.past_participants,
                e["past"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(
                        |v| proto::PastParticipants::decode(unhex(v.as_str().unwrap()).as_slice())
                            .unwrap()
                    )
                    .collect::<Vec<_>>()
            );
            assert_eq!(result.chats.len(), e["chats"].as_array().unwrap().len());
            for (chat, e) in result.chats.iter().zip(e["chats"].as_array().unwrap()) {
                assert_eq!(
                    chat.conversation,
                    proto::Conversation::decode(unhex(e["wire"].as_str().unwrap()).as_slice())
                        .unwrap()
                );
                assert_eq!(chat.last_message_recv_timestamp, e["received"].as_f64());
            }
        }
    }
}
struct Split<'a> {
    bytes: &'a [u8],
    size: usize,
}
impl Read for Split<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let count = out.len().min(self.bytes.len()).min(self.size);
        out[..count].copy_from_slice(&self.bytes[..count]);
        self.bytes = &self.bytes[count..];
        Ok(count)
    }
}
#[test]
fn strict_zlib_inflation_matches_node_at_stream_boundaries() {
    for case in fixtures()["inflation"].as_array().unwrap() {
        let bytes = unhex(case["input"].as_str().unwrap());
        for size in [1, 7, 65536] {
            let result = inflate(Split {
                bytes: &bytes,
                size,
            });
            assert_eq!(
                result.is_err(),
                case["error"].is_string(),
                "{}:{} split{size}",
                case["size"],
                case["variant"]
            );
            if let Ok(output) = result {
                assert_eq!(output, unhex(case["output"].as_str().unwrap()));
            }
        }
    }
}
#[tokio::test]
async fn inline_history_precedes_transport_and_policy_preserves_source_defaults() {
    let input = unhex(fixtures()["cases"][0]["input"].as_str().unwrap());
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&input).unwrap();
    let compressed = encoder.finish().unwrap();
    let downloader = Downloader::new(|_| async { panic!("inline must bypass the transport") });
    let data = downloader
        .download_and_process(proto::message::HistorySyncNotification {
            initial_hist_bootstrap_inline_payload: Some(compressed),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(data.chats.len(), 1);
    assert_eq!(data.messages.len(), 3);
    assert!(matches!(
        downloader
            .download_and_process(proto::message::HistorySyncNotification {
                initial_hist_bootstrap_inline_payload: Some(vec![]),
                ..Default::default()
            })
            .await,
        Err(Error::Truncated)
    ));
    for sync_type in [None, Some(0), Some(2), Some(6), Some(9), Some(99)] {
        let n = proto::message::HistorySyncNotification {
            sync_type,
            ..Default::default()
        };
        assert_eq!(
            Policy::default().should_process(&n),
            matches!(sync_type, Some(0 | 6 | 9))
        );
        assert_eq!(
            Policy::new(|_| true).should_process(&n),
            matches!(sync_type, Some(0 | 2 | 6 | 9))
        );
    }
    let n = proto::message::HistorySyncNotification {
        chunk_order: Some(0),
        ..Default::default()
    };
    let message = proto::Message {
        protocol_message: Some(Box::new(proto::message::ProtocolMessage {
            history_sync_notification: Some(n.clone()),
            ..Default::default()
        })),
        ..Default::default()
    };
    let wrapped = proto::Message {
        ephemeral_message: Some(Box::new(proto::message::FutureProofMessage {
            message: Some(Box::new(message)),
        })),
        ..Default::default()
    };
    assert_eq!(notification(Some(&wrapped)), Some(n));
}
#[tokio::test]
async fn encrypted_https_history_inflates_without_buffering_compressed_download() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        use tokio_rustls::{
            TlsAcceptor,
            rustls::{
                self,
                pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
            },
        };
        let cert = include_bytes!("fixtures/media-test-tls-cert.der");
        let key = include_bytes!("fixtures/media-test-tls-key.der");
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(cert.to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.to_vec())),
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("localhost:{}", listener.local_addr().unwrap().port());
        let mut history = proto::HistorySync::decode(
            unhex(fixtures()["cases"][0]["input"].as_str().unwrap()).as_slice(),
        )
        .unwrap();
        history.conversations[0].messages[0]
            .message
            .as_mut()
            .unwrap()
            .message = Some(proto::Message {
            conversation: Some("history-body".repeat(20000)),
            ..Default::default()
        });
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        zlib.write_all(&history.encode_to_vec()).unwrap();
        let compressed = zlib.finish().unwrap();
        let keys = media::Keys::derive(&[9; 32], media::MediaType::History).unwrap();
        let mut encrypted = vec![];
        media::encrypt_stream(compressed.as_slice(), &mut encrypted, &keys, None).unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = TlsAcceptor::from(Arc::new(tls))
                .accept(socket)
                .await
                .unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                header.push(socket.read_u8().await.unwrap());
            }
            let header = String::from_utf8(header).unwrap();
            assert!(header.starts_with("GET /history "));
            assert!(
                header
                    .to_lowercase()
                    .contains("origin: https://web.whatsapp.com")
            );
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        encrypted.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            for chunk in encrypted.chunks(13) {
                socket.write_all(chunk).await.unwrap();
            }
            socket.shutdown().await.unwrap();
        });
        let client = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_der(cert).unwrap())
            .build()
            .unwrap();
        let downloader = Downloader::from_http(
            media::HttpClient::with_clients(client.clone(), client),
            media::DownloadOptions {
                host: Some(host),
                ..Default::default()
            },
        );
        let downloaded = downloader
            .download(proto::message::HistorySyncNotification {
                media_key: Some(vec![9; 32]),
                direct_path: Some("/history".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(downloaded, history);
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[test]
fn on_demand_history_requests_match_original_protobuf_bytes() {
    use prost::Message as _;
    // Bytes produced by the upstream fetchMessageHistory request object and protobufjs.
    for (count, jid, from_me, id, timestamp, expected) in [
        (
            50,
            "200@s.whatsapp.net",
            false,
            "OLDEST",
            1700000000000,
            "080322270a1232303040732e77686174736170702e6e657412064f4c44455354180020322880d095ffbc31",
        ),
        (
            1,
            "group@g.us",
            true,
            "X",
            0,
            "080322150a0a67726f757040672e7573120158180120012800",
        ),
    ] {
        let key = baileys_rs::proto::MessageKey {
            remote_jid: Some(jid.into()),
            from_me: Some(from_me),
            id: Some(id.into()),
            participant: None,
        };
        let bytes = baileys_rs::history::on_demand_request(count, &key, timestamp).encode_to_vec();
        let actual: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(actual, expected);
    }
}
/// Not upstream: the inflated protobuf is kept byte for byte, unknown fields
/// included, from an inline payload and from a raw downloader.
#[tokio::test]
async fn raw_history_bytes_are_kept_when_asked() {
    let mut input = unhex(fixtures()["cases"][0]["input"].as_str().unwrap());
    // Field 99, varint 1: unknown to the schema.
    input.extend([0x98, 0x06, 0x01]);
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&input).unwrap();
    let inline = proto::message::HistorySyncNotification {
        initial_hist_bootstrap_inline_payload: Some(encoder.finish().unwrap()),
        ..Default::default()
    };
    let downloader = Downloader::new(|_| async { panic!("inline must bypass the transport") });
    let (data, raw) = downloader
        .download_and_process_raw(inline.clone(), true)
        .await
        .unwrap();
    assert_eq!(data.messages.len(), 3);
    assert_eq!(raw.unwrap().as_slice(), input.as_slice());
    let (_, raw) = downloader
        .download_and_process_raw(inline, false)
        .await
        .unwrap();
    assert!(raw.is_none());
    let bytes = input.clone();
    let downloader = Downloader::new_raw(move |_| {
        let bytes = bytes.clone();
        async move { Ok(bytes) }
    });
    let notification = proto::message::HistorySyncNotification::default();
    let (data, raw) = downloader
        .download_and_process_raw(notification.clone(), true)
        .await
        .unwrap();
    assert_eq!(data.messages.len(), 3);
    assert_eq!(raw.unwrap().as_slice(), input.as_slice());
    assert_eq!(
        downloader.download_and_process(notification).await.unwrap(),
        data
    );
}
#[test]
fn history_privacy_tokens_and_concurrent_index_writes_are_not_lost() {
    use baileys_rs::{auth::SqliteAuthStore, privacy};
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteAuthStore::open(dir.path()).unwrap();
    let rounds = 300;
    let history = {
        let privacy = privacy::Repository::new(store.clone());
        std::thread::spawn(move || {
            for i in 0..rounds {
                let chats = [Chat {
                    conversation: proto::Conversation {
                        id: format!("1{i:03}@s.whatsapp.net"),
                        tc_token: Some(vec![1]),
                        tc_token_timestamp: Some(100),
                        ..Default::default()
                    },
                    last_message_recv_timestamp: None,
                    runtime_fields: Default::default(),
                }];
                privacy.store_from_history(&chats).unwrap();
            }
        })
    };
    let issued = {
        let privacy = privacy::Repository::new(store.clone());
        std::thread::spawn(move || {
            for i in 0..rounds {
                privacy
                    .mark_issued(&format!("2{i:03}@s.whatsapp.net"), 100)
                    .unwrap();
            }
        })
    };
    history.join().unwrap();
    issued.join().unwrap();
    let index = privacy::Repository::new(store).read_index().unwrap();
    let index: std::collections::BTreeSet<_> = index.into_iter().collect();
    assert_eq!(index.len(), 2 * rounds, "index entries were lost");
}
/// Upstream 7.3.1 (dd5f5d16): unpacking stops once it passes the limit; the
/// limit itself is still allowed.
#[test]
fn inflation_stops_past_the_size_limit() {
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&[7u8; 200_000]).unwrap();
    let compressed = encoder.finish().unwrap();
    for size in [1, 7, 65536] {
        let split = || Split {
            bytes: &compressed,
            size,
        };
        assert_eq!(
            baileys_rs::history::inflate_limited(split(), 200_000)
                .unwrap()
                .len(),
            200_000
        );
        assert!(matches!(
            baileys_rs::history::inflate_limited(split(), 199_999),
            Err(baileys_rs::history::Error::TooLarge)
        ));
    }
}
/// The limit applies to an inline payload with the default of 256 MiB.
#[tokio::test]
async fn an_inline_history_past_256_mib_is_refused() {
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    let chunk = vec![0u8; 1 << 20];
    for _ in 0..256 {
        encoder.write_all(&chunk).unwrap();
    }
    encoder.write_all(&[0]).unwrap();
    let compressed = encoder.finish().unwrap();
    let downloader = Downloader::new(|_| async { panic!("inline must bypass the transport") });
    let result = downloader
        .download_and_process(proto::message::HistorySyncNotification {
            initial_hist_bootstrap_inline_payload: Some(compressed),
            ..Default::default()
        })
        .await;
    assert!(matches!(result, Err(baileys_rs::history::Error::TooLarge)));
}

/// Upstream master #3399 (2b428445): over the real HTTP downloader, a closed
/// port and a body that breaks off are network errors, which a bootstrap
/// chunk is downloaded again for; an HTTP status is not.
#[tokio::test]
async fn real_download_failures_are_told_apart_as_upstream_does() {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        use tokio_rustls::{
            TlsAcceptor,
            rustls::{
                self,
                pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
            },
        };
        let cert = include_bytes!("fixtures/media-test-tls-cert.der");
        let key = include_bytes!("fixtures/media-test-tls-key.der");
        let tls = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(cert.to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.to_vec())),
            )
            .unwrap(),
        );
        let client = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_der(cert).unwrap())
            .build()
            .unwrap();
        // Answers every request with `reply`, then closes.
        let serve = |reply: &'static [u8]| {
            let tls = tls.clone();
            async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let host = format!("localhost:{}", listener.local_addr().unwrap().port());
                tokio::spawn(async move {
                    while let Ok((socket, _)) = listener.accept().await {
                        let Ok(mut socket) = TlsAcceptor::from(tls.clone()).accept(socket).await
                        else {
                            continue;
                        };
                        let mut header = Vec::new();
                        while !header.ends_with(b"\r\n\r\n") {
                            match socket.read_u8().await {
                                Ok(byte) => header.push(byte),
                                Err(_) => break,
                            }
                        }
                        let _ = socket.write_all(reply).await;
                        let _ = socket.flush().await;
                        drop(socket);
                    }
                });
                host
            }
        };
        let closed = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("localhost:{}", listener.local_addr().unwrap().port())
        };
        let missing = serve(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
        let cut = serve(b"HTTP/1.1 200 OK\r\nContent-Length: 100000\r\nConnection: close\r\n\r\nonly a few bytes").await;
        for (host, network) in [(closed, true), (missing, false), (cut, true)] {
            let downloader = Downloader::from_http(
                media::HttpClient::with_clients(client.clone(), client.clone()),
                media::DownloadOptions {
                    host: Some(host.clone()),
                    ..Default::default()
                },
            );
            let error = downloader
                .download(proto::message::HistorySyncNotification {
                    media_key: Some(vec![9; 32]),
                    direct_path: Some("/history".into()),
                    sync_type: Some(0),
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert_eq!(is_network_error(&error), network, "{host}: {error:?}");
        }
    })
    .await
    .unwrap();
}
/// Upstream master #3275 (`history.test.ts`): votes and event responses that
/// newer clients attach as `messageAddOns` become `pollUpdates` and
/// `eventResponses`, oldest first, so each person keeps only the latest.
#[test]
fn history_message_add_ons_become_votes_and_responses() {
    use proto::message_add_on::MessageAddOnType;
    let voter = |id: &str, n: &str| proto::MessageKey {
        remote_jid: Some("g@g.us".into()),
        participant: Some(format!("{id}@s.whatsapp.net")),
        id: Some(n.into()),
        from_me: Some(false),
    };
    let vote = |who: &str, n: &str, option: u8, ms: i64, status: Option<i32>| proto::MessageAddOn {
        message_add_on_type: Some(MessageAddOnType::PollUpdate as i32),
        message_add_on_key: Some(voter(who, n)),
        sender_timestamp_ms: Some(ms),
        server_timestamp_ms: Some(ms + 1),
        status,
        legacy_message: Some(proto::LegacyMessage {
            poll_vote: Some(proto::message::PollVoteMessage {
                selected_options: if option == 0 {
                    vec![]
                } else {
                    vec![vec![option]]
                },
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let rsvp =
        |who: &str, n: &str, kind: i32, sender: Option<i64>, server: i64| proto::MessageAddOn {
            message_add_on_type: Some(MessageAddOnType::EventResponse as i32),
            message_add_on_key: Some(voter(who, n)),
            sender_timestamp_ms: sender,
            server_timestamp_ms: Some(server),
            legacy_message: Some(proto::LegacyMessage {
                event_response_message: Some(proto::message::EventResponseMessage {
                    response: Some(kind),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
    let message = proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some("g@g.us".into()),
            from_me: Some(true),
            id: Some("POLL".into()),
            ..Default::default()
        }),
        message_timestamp: Some(10),
        // Arrival order is not time order.
        message_add_ons: vec![
            vote("1", "V2", 2, 2_000, Some(4)),
            vote("1", "V1", 1, 1_000, None),
            vote("2", "V3", 0, 3_000, Some(3)),
            vote("2", "V4", 3, 1_500, None),
            rsvp("1", "R2", 2, Some(2_000), 9),
            rsvp("1", "R1", 1, None, 1_000),
        ],
        ..Default::default()
    };
    let mut legacy = message.clone();
    legacy.poll_updates = vec![proto::PollUpdate {
        poll_update_message_key: Some(voter("3", "LEGACY")),
        ..Default::default()
    }];
    let wrap = |message: proto::WebMessageInfo| proto::HistorySync {
        sync_type: 3,
        conversations: vec![proto::Conversation {
            id: "g@g.us".into(),
            messages: vec![proto::HistorySyncMsg {
                message: Some(message),
                msg_order_id: None,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let item_with_legacy = wrap(legacy);
    let mut item = wrap(message);
    let result = process(&mut item).unwrap();
    let message = &result.messages[0];
    let votes: Vec<_> = message
        .poll_updates
        .iter()
        .map(|u| {
            (
                u.poll_update_message_key
                    .as_ref()
                    .unwrap()
                    .id
                    .clone()
                    .unwrap(),
                u.vote.as_ref().unwrap().selected_options.clone(),
                u.unread,
            )
        })
        .collect();
    // voter 1's latest is V2 (read); voter 2's latest is an empty vote, kept
    // so the older V4 can't bring theirs back; Map order is first seen.
    assert_eq!(
        votes,
        [
            ("V2".to_owned(), vec![vec![2u8]], Some(false)),
            ("V3".to_owned(), vec![], Some(true)),
        ]
    );
    let responses: Vec<_> = message
        .event_responses
        .iter()
        .map(|r| {
            (
                r.event_response_message_key
                    .as_ref()
                    .unwrap()
                    .id
                    .clone()
                    .unwrap(),
                r.event_response_message.as_ref().unwrap().timestamp_ms,
                r.timestamp_ms,
                r.unread,
            )
        })
        .collect();
    // R1 has no sender time, so it sorts by server time (1000) before R2 (2000).
    assert_eq!(
        responses,
        [("R2".to_owned(), Some(2_000), Some(9), Some(true))]
    );
    // Legacy fields already present win over the add-ons.
    let mut item = item_with_legacy.clone();
    let legacy = process(&mut item).unwrap();
    assert_eq!(legacy.messages[0].poll_updates.len(), 1);
    assert_eq!(
        legacy.messages[0].poll_updates[0]
            .poll_update_message_key
            .as_ref()
            .unwrap()
            .id
            .as_deref(),
        Some("LEGACY")
    );
    // The chat's first message carries them too.
    assert_eq!(
        result.chats[0].conversation.messages[0]
            .message
            .as_ref()
            .unwrap()
            .poll_updates
            .len(),
        2
    );
}
/// Upstream master #3275 (`hydrateLegacyAddOns`): an explicit 0 sender time on
/// an event-response add-on is a truthy protobufjs Long and replaces the
/// response's own time; an absent one leaves it.
#[test]
fn history_event_response_keeps_an_explicit_zero_sender_time() {
    use proto::message_add_on::MessageAddOnType;
    for (sender, expected) in [(Some(0), Some(0)), (None, Some(7_000))] {
        let message = proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some("200@s.whatsapp.net".into()),
                from_me: Some(true),
                id: Some("EVENT".into()),
                ..Default::default()
            }),
            message_timestamp: Some(10),
            message_add_ons: vec![proto::MessageAddOn {
                message_add_on_type: Some(MessageAddOnType::EventResponse as i32),
                message_add_on_key: Some(proto::MessageKey {
                    remote_jid: Some("200@s.whatsapp.net".into()),
                    from_me: Some(false),
                    id: Some("R".into()),
                    ..Default::default()
                }),
                sender_timestamp_ms: sender,
                server_timestamp_ms: Some(5_000),
                legacy_message: Some(proto::LegacyMessage {
                    event_response_message: Some(proto::message::EventResponseMessage {
                        response: Some(1),
                        timestamp_ms: Some(7_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut item = proto::HistorySync {
            sync_type: 3,
            conversations: vec![proto::Conversation {
                id: "200@s.whatsapp.net".into(),
                messages: vec![proto::HistorySyncMsg {
                    message: Some(message),
                    msg_order_id: None,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let result = process(&mut item).unwrap();
        let response = &result.messages[0].event_responses[0];
        assert_eq!(
            response
                .event_response_message
                .as_ref()
                .unwrap()
                .timestamp_ms,
            expected,
            "{sender:?}"
        );
    }
}
