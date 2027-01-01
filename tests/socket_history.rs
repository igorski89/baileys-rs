#[allow(dead_code)]
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::KeyPair,
    history, messages, proto,
    socket::{Config, Event, Socket},
};
use prost::Message as _;
use serde_json::{Value, json};
use socket_peer::{Peer, ROOT_PRIVATE};
use std::io::Write;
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
fn wire(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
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
fn store(old: bool) -> SqliteAuthStore {
    let store = SqliteAuthStore::in_memory().unwrap();
    let mut creds = store.load_credentials().unwrap();
    creds.me = Some(Contact {
        id: "100@s.whatsapp.net".into(),
        ..Default::default()
    });
    if old {
        creds.processed_history_messages.push(MinimalMessage {
            key: Some(proto::MessageKey {
                id: Some("OLD".into()),
                ..Default::default()
            }),
            message_timestamp: Some(9),
        });
    }
    store.save_credentials(&creds).unwrap();
    store
}
#[tokio::test]
async fn history_protocol_policy_self_guards_records_failures_and_metadata_match_source() {
    timeout(Duration::from_secs(90),async{
        let cases:Value=serde_json::from_str(include_str!("fixtures/history.json")).unwrap();
        for buffered in [true,false]{for case in cases["protocolCases"].as_array().unwrap(){
            let store=store(case["old"].as_bool().unwrap());let(listener,mut config)=setup().await;let enabled=case["enabled"].as_bool().unwrap();config.history_policy=history::Policy::new(move |_|enabled);
            let payload=unhex(case["payload"].as_str().unwrap());let fail=case["fail"].as_bool().unwrap();config.history_downloader=Some(history::Downloader::new(move |_|{let payload=payload.clone();async move{if fail{Err(history::Error::Input("download failed"))}else{Ok(proto::HistorySync::decode(payload.as_slice()).unwrap())}}}));
            let server=tokio::spawn(async move{let mut peer=Peer::accept(listener.accept().await.unwrap().0).await;peer.closed().await;});
            let(socket,mut events)=Socket::connect(config,store.clone()).await.unwrap();while events.try_recv().is_ok(){}
            let message=proto::WebMessageInfo::decode(unhex(case["message"].as_str().unwrap()).as_slice()).unwrap();let envelope=messages::Envelope{message,key_metadata:Default::default(),category:None,retry_count:None,author:"100@s.whatsapp.net".into(),sender:"100@s.whatsapp.net".into(),protobuf:false,
            status: Default::default(),};
            if buffered{socket.buffer_events();}else{assert!(!socket.is_buffering_events());}let result=socket.upsert_message(&envelope,messages::own::UpsertKind::Notify).await;assert_eq!(result.is_err(),case["expected"]["error"].is_string(),"{}",case);
            socket.flush_events().unwrap();let mut observed=vec![];while let Ok(event)=events.try_recv(){match event {
                Event::CredentialsUpdated=>{let creds=store.load_credentials().unwrap();observed.push(json!({"name":"creds.update","records":creds.processed_history_messages.iter().map(|m|json!({"key":wire(&m.key.as_ref().unwrap().encode_to_vec()),"timestamp":m.message_timestamp.unwrap().to_string()})).collect::<Vec<_>>()}));},
                Event::MessagingHistorySet(set)=>{let mut value=json!({"name":"messaging-history.set","chunkOrder":set.chunk_order,"session":set.peer_data_request_session_id,"syncType":set.data.sync_type});if let Some(latest)=set.is_latest{value["isLatest"]=json!(latest)}assert_eq!(set.data.chats.len(),1);assert_eq!(set.data.contacts.len(),1);observed.push(value);},
                Event::MessagingHistoryError(failure)=>observed.push(json!({"name":"messaging-history.error","chunkOrder":failure.chunk_order,"syncType":failure.sync_type})),_=>{}
            }}
            // `upsert_message` runs in a buffered function
            // (`with_buffered_events`, src/socket/group_effects.rs), whose
            // timed flush is taken here at once, so the unbuffered pass checks which events come (a failed
            // download records nothing) but not the buffer's isLatest default.
            let strip=|v:Value|->Value{let mut v=v;for e in v.as_array_mut().into_iter().flatten(){if !buffered{e.as_object_mut().unwrap().remove("isLatest");}}v};
            // Upstream master #3640 (b3c2d0c5): a buffered sync chunk that came
            // without `isLatest` goes out without it, as unbuffered, not with the
            // 7.3 buffer's `false` this fixture recorded (the on-demand rows);
            // upstream's own buffer at b3c2d0c5 does so in
            // tests/fixtures/event_buffer_history.json's first stream.
            let mut expected=case["expected"][if buffered{"bufferedEvents"}else{"events"}].clone();
            if buffered{let plain:Vec<Value>=case["expected"]["events"].as_array().unwrap().clone();for e in expected.as_array_mut().into_iter().flatten(){if e["name"]=="messaging-history.set"&&plain.iter().any(|p|p["name"]=="messaging-history.set"&&p.get("isLatest").is_none()){e.as_object_mut().unwrap().remove("isLatest");}}}
            assert_eq!(strip(json!(observed)),strip(expected),"buffered={buffered} {}",case);
            let ids:Vec<_>=case["expected"]["keys"].as_object().unwrap().keys().cloned().collect();let tokens=store.get(KeyCategory::Tctoken,&ids).unwrap();let mut observed=json!({});for(id,value)in tokens{let KeyValue::Tctoken(token)=value else{panic!()};let mut value=serde_json::to_value(&token).unwrap();value["token"]=json!(wire(&token.token));observed[id]=value;}assert_eq!(observed,case["expected"]["keys"]);
            if !case["expected"]["maps"].as_array().unwrap().is_empty(){assert_eq!(baileys_rs::signal::mapping::Store::new(store.clone()).get_lid_for_pn("200@s.whatsapp.net").unwrap().as_deref(),Some("201@lid"));}
            socket.close().await.unwrap();server.await.unwrap();
        }}
    }).await.unwrap();
}
#[tokio::test]
async fn actual_history_notifications_receipt_inline_inflate_and_preserve_latest_across_reconnect()
{
    timeout(Duration::from_secs(60), async {
        let dir = tempfile::tempdir().unwrap();
        let persistent = SqliteAuthStore::open(dir.path()).unwrap();
        let creds = store(false).load_credentials().unwrap();
        persistent.save_credentials(&creds).unwrap();
        let history = proto::HistorySync {
            sync_type: 3,
            conversations: vec![proto::Conversation {
                id: "200@s.whatsapp.net".into(),
                lid_jid: Some("201@lid".into()),
                messages: vec![proto::HistorySyncMsg {
                    message: Some(proto::WebMessageInfo {
                        key: Some(proto::MessageKey {
                            remote_jid: Some("200@s.whatsapp.net".into()),
                            from_me: Some(false),
                            id: Some("old-message".into()),
                            ..Default::default()
                        }),
                        message_timestamp: Some(15),
                        ..Default::default()
                    }),
                    msg_order_id: Some(99),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        zlib.write_all(&history.encode_to_vec()).unwrap();
        let bytes = zlib.finish().unwrap();
        for latest in [true, false] {
            let (listener, mut config) = setup().await;
            // Not upstream: the inflated payload too, on the first pass only.
            config.emit_history_payloads = latest;
            let inflated = history.encode_to_vec();
            let bytes = bytes.clone();
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                // Upstream master #3604: a chunk is confirmed by a logged-in
                // connection.
                peer.send(BinaryNode::new("success")).await;
                let message = proto::Message {
                    protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                        r#type: Some(
                            proto::message::protocol_message::Type::HistorySyncNotification as i32,
                        ),
                        history_sync_notification: Some(proto::message::HistorySyncNotification {
                            sync_type: Some(3),
                            initial_hist_bootstrap_inline_payload: Some(bytes),
                            chunk_order: Some(0),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                peer.send(
                    BinaryNode::new("message")
                        .attr("id", "HISTORY")
                        .attr("from", "100@s.whatsapp.net")
                        .attr("t", "1700000000")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("plaintext")
                                .with_content(NodeContent::Bytes(message.encode_to_vec())),
                        ])),
                )
                .await;
                let mut history_receipt = false;
                let mut delivery_receipt = false;
                let mut probe = false;
                // Upstream master #3604: the `hist_sync` receipt comes once the
                // chunk is finished, after its event, so it may follow the probe.
                while !(history_receipt && probe) {
                    let node = peer.read().await;
                    if node.tag == "receipt"
                        && node.attrs.get("type").is_some_and(|v| v == "hist_sync")
                    {
                        assert!(delivery_receipt);
                        history_receipt = true;
                    }
                    if node.tag == "receipt"
                        && node.attrs.get("type").is_some_and(|t| t == "sender")
                    {
                        delivery_receipt = true;
                    }
                    if node.tag == "iq" {
                        assert_eq!(node.attrs["xmlns"], "probe");
                        assert!(delivery_receipt);
                        peer.result(&node).await;
                        probe = true;
                    }
                }
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, persistent.clone()).await.unwrap();
            let mut payload = None;
            loop {
                let event = events.recv().await.unwrap();
                if let Event::HistorySyncPayload(p) = &event {
                    payload = Some(p.clone());
                }
                // Upstream master #3282: history pairs are saved silently;
                // they go out in the set's `lidPnMappings`.
                if let Event::LidMappingsSaved(pairs) = &event {
                    assert!(pairs.iter().all(|p| p.lid != "201@lid"));
                }
                if let Event::MessagingHistorySet(set) = event {
                    match &payload {
                        Some(p) => {
                            assert!(latest);
                            assert_eq!(p.bytes.as_slice(), inflated.as_slice());
                            assert_eq!(p.message_id.as_deref(), Some("HISTORY"));
                            assert_eq!(p.sync_type, Some(3));
                        }
                        None => assert!(!latest),
                    }
                    assert_eq!(set.is_latest, Some(latest));
                    assert_eq!(set.data.lid_pn_mappings.len(), 1);
                    assert_eq!(set.data.messages.len(), 1);
                    assert_eq!(set.data.chats[0].last_message_recv_timestamp, Some(15.0));
                    assert!(
                        set.data.chats[0].conversation.messages[0]
                            .msg_order_id
                            .is_none()
                    );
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
            // Upstream master #3604: finished (receipt sent, recorded) after
            // its event.
            let expected = if latest { 1 } else { 2 };
            for _ in 0..400 {
                if persistent
                    .load_credentials()
                    .unwrap()
                    .processed_history_messages
                    .len()
                    == expected
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            socket.close().await.unwrap();
            server.await.unwrap();
            assert_eq!(
                SqliteAuthStore::open(dir.path())
                    .unwrap()
                    .load_credentials()
                    .unwrap()
                    .processed_history_messages
                    .len(),
                if latest { 1 } else { 2 }
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn history_status_precedes_download_checks_policy_once_and_accepts_nonself_progress() {
    use history::ProgressState;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    timeout(Duration::from_secs(60),async {
        let(listener,mut config)=setup().await;
        let count=Arc::new(AtomicUsize::new(0));let checked=count.clone();
        config.history_policy=history::Policy::new(move |_|{checked.fetch_add(1,Ordering::SeqCst);true});
        let (entered,seen)=tokio::sync::oneshot::channel();
        let entered=Arc::new(std::sync::Mutex::new(Some(entered)));
        config.history_downloader=Some(history::Downloader::new(move |_|{
            let entered=entered.clone();async move{
                if let Some(entered)=entered.lock().unwrap().take(){let _=entered.send(());}
                std::future::pending::<Result<proto::HistorySync,history::Error>>().await
            }
        }));
        let server=tokio::spawn(async move{let mut peer=Peer::accept(listener.accept().await.unwrap().0).await;peer.closed().await;});
        let(socket,mut events)=Socket::connect(config,store(false)).await.unwrap();
        // Upstream's startup sync-disabled check asks once per processable type.
        assert_eq!(count.load(Ordering::SeqCst),7);count.store(0,Ordering::SeqCst);
        let mut envelope=messages::Envelope {
            message:proto::WebMessageInfo {key:Some(proto::MessageKey {remote_jid:Some("100@s.whatsapp.net".into()),id:Some("BOOT".into()),from_me:Some(true),participant:None}),message:Some(proto::Message {protocol_message:Some(Box::new(proto::message::ProtocolMessage {r#type:Some(5),history_sync_notification:Some(proto::message::HistorySyncNotification {sync_type:Some(0),..Default::default()}),..Default::default()})),..Default::default()}),..Default::default()},
            key_metadata:Default::default(),category:None,retry_count:None,author:"100@s.whatsapp.net".into(),sender:"100@s.whatsapp.net".into(),protobuf:false,
            status: Default::default(),
        };
        let mut operation=Box::pin(socket.upsert_message(&envelope,messages::own::UpsertKind::Notify));
        tokio::select!{result=&mut operation=>panic!("download unexpectedly completed {result:?}"),result=seen=>result.unwrap()}
        let status=loop{if let Event::MessagingHistoryStatus(status)=events.recv().await.unwrap(){break status;}};
        assert_eq!(status.sync_type,0);assert_eq!(status.status,ProgressState::Complete);assert!(status.explicit);
        assert!(socket.is_buffering_events());assert_eq!(count.load(Ordering::SeqCst),1);
        drop(operation);socket.flush_events().unwrap();while events.try_recv().is_ok(){}
        envelope.message.key.as_mut().unwrap().from_me=Some(false);
        envelope.message.message.as_mut().unwrap().protocol_message.as_mut().unwrap().history_sync_notification=Some(proto::message::HistorySyncNotification {sync_type:Some(3),progress:Some(100),..Default::default()});
        socket.upsert_message(&envelope,messages::own::UpsertKind::Notify).await.unwrap();
        let status=loop{if let Event::MessagingHistoryStatus(status)=events.recv().await.unwrap(){break status;}};
        assert_eq!(status.sync_type,3);assert!(status.explicit);assert_eq!(count.load(Ordering::SeqCst),2);
        socket.upsert_message(&envelope,messages::own::UpsertKind::Notify).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst),3);
        assert!(!std::iter::from_fn(||events.try_recv().ok()).any(|event|matches!(event,Event::MessagingHistoryStatus(_))));
        socket.close().await.unwrap();server.await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn on_demand_history_waits_for_the_answering_set_and_times_out_or_closes() {
    timeout(Duration::from_secs(60), async {
        let chat = "200@s.whatsapp.net";
        let history = proto::HistorySync {
            sync_type: 6,
            conversations: vec![proto::Conversation {
                id: chat.into(),
                messages: vec![proto::HistorySyncMsg {
                    message: Some(proto::WebMessageInfo {
                        key: Some(proto::MessageKey {
                            remote_jid: Some(chat.into()),
                            from_me: Some(false),
                            id: Some("older".into()),
                            ..Default::default()
                        }),
                        message_timestamp: Some(5),
                        ..Default::default()
                    }),
                    msg_order_id: None,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        zlib.write_all(&history.encode_to_vec()).unwrap();
        let bytes = zlib.finish().unwrap();
        let (listener, config) = setup().await;
        let (send, sent) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            sent.await.unwrap();
            let message = proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(
                        proto::message::protocol_message::Type::HistorySyncNotification as i32,
                    ),
                    history_sync_notification: Some(proto::message::HistorySyncNotification {
                        sync_type: Some(6),
                        initial_hist_bootstrap_inline_payload: Some(bytes),
                        peer_data_request_session_id: Some("REQ".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            };
            peer.send(
                BinaryNode::new("message")
                    .attr("id", "ONDEMAND")
                    .attr("from", "100@s.whatsapp.net")
                    .attr("t", "1700000000")
                    .with_content(NodeContent::Children(vec![
                        BinaryNode::new("plaintext")
                            .with_content(NodeContent::Bytes(message.encode_to_vec())),
                    ])),
            )
            .await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store(true)).await.unwrap();
        // Another request's answer is not taken for this one.
        let other = socket.subscribe();
        let waiting = socket.subscribe();
        send.send(()).unwrap();
        let set = socket
            .wait_for_history_set(waiting, "REQ", chat, Duration::from_secs(20))
            .await
            .unwrap();
        assert_eq!(set.data.sync_type, 6);
        assert_eq!(set.peer_data_request_session_id.as_deref(), Some("REQ"));
        assert_eq!(set.data.messages.len(), 1);
        // A phone that answered under another session id still matches by chat.
        assert!(set.answers("PHONE-ID", chat));
        assert!(!set.answers("PHONE-ID", "300@s.whatsapp.net"));
        assert!(matches!(
            socket
                .wait_for_history_set(
                    other,
                    "ELSE",
                    "300@s.whatsapp.net",
                    Duration::from_millis(50)
                )
                .await,
            Err(baileys_rs::socket::Error::Timeout)
        ));
        let pending = socket.subscribe();
        let closer = socket.clone();
        let close = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            closer.close().await.unwrap();
        });
        assert!(matches!(
            socket
                .wait_for_history_set(pending, "REQ2", chat, Duration::from_secs(20))
                .await,
            Err(baileys_rs::socket::Error::Closed(_))
        ));
        close.await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn full_history_config_takes_the_full_sync() {
    let config = Config::full_history();
    assert_eq!(
        config.payload.browser,
        baileys_rs::connection::Browser::windows("Desktop")
    );
    assert!(config.payload.sync_full_history);
    let full = proto::message::HistorySyncNotification {
        sync_type: Some(2),
        ..Default::default()
    };
    assert!(config.history_policy.should_process(&full));
    assert!(!Config::default().history_policy.should_process(&full));
}

/// Upstream master #3399: a bootstrap chunk whose download keeps failing on
/// the network is tried 3 times on an open connection, then reported as
/// `messaging-history.error`, and nothing of it is imported.
#[tokio::test]
async fn a_failed_bootstrap_chunk_is_retried_and_reported() {
    timeout(Duration::from_secs(60), async {
        let store = store(false);
        let (listener, mut config) = setup().await;
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let counter = calls.clone();
        config.history_downloader = Some(history::Downloader::new(move |_| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async {
                Err(history::Error::Io(std::io::Error::from(
                    std::io::ErrorKind::ConnectionReset,
                )))
            }
        }));
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(20)).await.unwrap();
        while events.try_recv().is_ok() {}
        let message = proto::WebMessageInfo {
            key: Some(proto::MessageKey {
                remote_jid: Some("100@s.whatsapp.net".into()),
                from_me: Some(true),
                id: Some("HIST".into()),
                participant: None,
            }),
            message: Some(proto::Message {
                protocol_message: Some(Box::new(proto::message::ProtocolMessage {
                    r#type: Some(5),
                    history_sync_notification: Some(proto::message::HistorySyncNotification {
                        sync_type: Some(0),
                        chunk_order: Some(2),
                        direct_path: Some("/history".into()),
                        media_key: Some(vec![9; 32]),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }),
            message_timestamp: Some(1_700_000_000),
            ..Default::default()
        };
        let envelope = messages::Envelope {
            message,
            key_metadata: Default::default(),
            category: None,
            retry_count: None,
            author: "100@s.whatsapp.net".into(),
            sender: "100@s.whatsapp.net".into(),
            protobuf: false,
            status: Default::default(),
        };
        assert!(
            socket
                .upsert_message(&envelope, messages::own::UpsertKind::Notify)
                .await
                .is_err()
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        let failure = timeout(Duration::from_secs(60), async {
            loop {
                match events.recv().await.unwrap() {
                    Event::MessagingHistoryError(failure) => return failure,
                    Event::MessagingHistorySet(_) => panic!("nothing is imported"),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            failure,
            history::DownloadFailure {
                sync_type: Some(0),
                chunk_order: Some(2),
                peer_data_request_session_id: None,
                retriable: true,
                attempts: 3,
            }
        );
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
/// Upstream master #3268: a chunk that isn't a conversation chunk (push names,
/// non-blocking data, statuses) is not recorded and is never the latest, even
/// as the first chunk; the first conversation chunk after it is.
#[tokio::test]
async fn only_conversation_chunks_are_recorded_and_can_be_the_latest() {
    timeout(Duration::from_secs(90), async {
        let cases: Value = serde_json::from_str(include_str!("fixtures/history.json")).unwrap();
        // the first conversation chunk of a fresh login, sent by us
        let case = &cases["protocolCases"][28];
        assert_eq!(case["syncType"], 0);
        for (sync_type, latest, records) in
            [(0, true, 1), (4, false, 0), (5, false, 0), (1, false, 0)]
        {
            let store = store(false);
            let (listener, mut config) = setup().await;
            config.history_policy = history::Policy::new(|_| true);
            let payload = unhex(case["payload"].as_str().unwrap());
            config.history_downloader = Some(history::Downloader::new(move |_| {
                let payload = payload.clone();
                async move { Ok(proto::HistorySync::decode(payload.as_slice()).unwrap()) }
            }));
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
                peer.closed().await;
            });
            let (socket, mut events) = Socket::connect(config, store.clone()).await.unwrap();
            while events.try_recv().is_ok() {}
            let mut message =
                proto::WebMessageInfo::decode(unhex(case["message"].as_str().unwrap()).as_slice())
                    .unwrap();
            message
                .message
                .as_mut()
                .unwrap()
                .protocol_message
                .as_mut()
                .unwrap()
                .history_sync_notification
                .as_mut()
                .unwrap()
                .sync_type = Some(sync_type);
            let envelope = messages::Envelope {
                message,
                key_metadata: Default::default(),
                category: None,
                retry_count: None,
                author: "100@s.whatsapp.net".into(),
                sender: "100@s.whatsapp.net".into(),
                protobuf: false,
                status: Default::default(),
            };
            socket.buffer_events();
            socket
                .upsert_message(&envelope, messages::own::UpsertKind::Notify)
                .await
                .unwrap();
            socket.flush_events().unwrap();
            let mut seen = None;
            while let Ok(event) = events.try_recv() {
                if let Event::MessagingHistorySet(set) = event {
                    seen = Some(set.is_latest);
                }
            }
            assert_eq!(seen, Some(Some(latest)), "sync type {sync_type}");
            assert_eq!(
                store
                    .load_credentials()
                    .unwrap()
                    .processed_history_messages
                    .len(),
                records,
                "sync type {sync_type}"
            );
            socket.close().await.unwrap();
            server.await.unwrap();
        }
    })
    .await
    .unwrap();
}
