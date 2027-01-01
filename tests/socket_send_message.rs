#[path = "support/json_numbers.rs"]
mod json_numbers;
#[path = "support/socket_peer.rs"]
mod socket_peer;
use baileys_rs::{
    auth::*,
    binary::{BinaryNode, NodeContent},
    crypto::{self, KeyPair},
    messages, proto,
    signal::direct,
    socket::{Config, Event, SendOptions, Socket},
};
use messages::{
    generation::{self, Content, GenerationHooks, Modifiers},
    own,
};
use prost::Message as _;
use socket_peer::{Peer, ROOT_PRIVATE};
use std::sync::{Arc, Mutex};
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
struct Hooks(Arc<Mutex<Option<Socket>>>);
impl generation::ContentHooks for Hooks {
    fn now_ms(&self) -> Result<i64, generation::Error> {
        Ok(1_700_000_000_123)
    }
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![7; 32])
    }
    fn link_preview(
        &self,
        url: String,
    ) -> generation::HookFuture<'_, Option<generation::LinkPreview>> {
        let socket = self.0.lock().unwrap().clone().unwrap();
        Box::pin(async move {
            socket
                .query(
                    BinaryNode::new("iq")
                        .attr("type", "get")
                        .with_content(NodeContent::Children(vec![
                            BinaryNode::new("preview").attr("url", &url),
                        ])),
                    None,
                )
                .await
                .map_err(|e| generation::Error::Hook(e.to_string()))?;
            Ok(Some(generation::LinkPreview {
                matched_text: Some(url),
                title: Some("mock preview".into()),
                ..Default::default()
            }))
        })
    }
}
fn plaintext(repo: &direct::Repository, me: &str, enc: &BinaryNode) -> proto::Message {
    let kind = if enc.attrs["type"] == "pkmsg" {
        direct::MessageType::PreKey
    } else {
        direct::MessageType::Signal
    };
    let Some(NodeContent::Bytes(bytes)) = &enc.content else {
        panic!("missing ciphertext")
    };
    let bytes = repo.decrypt(me, kind, bytes).unwrap();
    proto::Message::decode(messages::unpad(&bytes).unwrap()).unwrap()
}
async fn next_own(events: &mut tokio::sync::broadcast::Receiver<Event>) -> Event {
    loop {
        let e = events.recv().await.unwrap();
        if matches!(
            e,
            Event::MessagesUpserted(_)
                | Event::MessageUpdates(_)
                | Event::MessageReactions(_)
                | Event::ChatsUpdated(_)
        ) {
            return e;
        }
    }
}
#[tokio::test]
async fn send_generates_encrypts_metadata_and_own_events_and_keeps_actor_responsive() {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let mut creds = store.load_credentials().unwrap();
        creds.account_settings.unarchive_chats = true;
        store.save_credentials(&creds).unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let own_device = baileys_rs::jid::Jid::parse(&me).and_then(|j| j.device);
        let routing = creds.routing_info.clone();
        let (_bob_store, bob, bundle) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("800:1@lid", &bundle)
            .unwrap();
        let (_, _, own_bundle) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("987654:2@lid", &own_bundle)
            .unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        store
            .set(&[KeyMutation::put(
                "800:1@lid",
                KeyValue::Tctoken(TcToken {
                    token: vec![1],
                    timestamp: Some(now.into()),
                    sender_timestamp: Some(now),
                    ..Default::default()
                }),
            )])
            .unwrap();
        let target = proto::MessageKey {
            remote_jid: Some("group@g.us".into()),
            id: Some("TARGET".into()),
            from_me: Some(false),
            ..Default::default()
        };
        let mut own_target = target.clone();
        own_target.from_me = Some(true);
        let cases = vec![
            (
                Content::text("visit https://example.com/path"),
                Modifiers::default(),
                None,
                None,
            ),
            (
                Content::Reaction(Box::new(proto::message::ReactionMessage {
                    key: Some(own_target.clone()),
                    text: Some("💚".into()),
                    ..Default::default()
                })),
                Modifiers::default(),
                None,
                None,
            ),
            (
                Content::Delete(target.clone()),
                Modifiers::default(),
                Some("8"),
                None,
            ),
            (
                Content::text("edited"),
                Modifiers {
                    edit: Some(own_target.clone()),
                    ..Default::default()
                },
                Some("1"),
                None,
            ),
            (
                Content::Pin {
                    key: own_target,
                    kind: 1,
                    duration_seconds: None,
                },
                Modifiers::default(),
                Some("2"),
                None,
            ),
            (
                Content::Poll(Box::new(generation::Poll {
                    name: "Poll".into(),
                    values: vec!["A".into()],
                    selectable_count: Some(1),
                    message_secret: Some(vec![8; 32]),
                    ..Default::default()
                })),
                Modifiers::default(),
                None,
                Some(("polltype", "creation")),
            ),
            (
                Content::Event(Box::new(generation::Event {
                    name: "Event".into(),
                    start_time: 1_700_000_000,
                    message_secret: Some(vec![9; 32]),
                    ..Default::default()
                })),
                Modifiers::default(),
                None,
                Some(("event_type", "creation")),
            ),
            (
                Content::PollVote(Box::new(generation::PollVote {
                    poll_key: target.clone(),
                    poll_creator_jid: "800@lid".into(),
                    voter_jid: "987654@lid".into(),
                    message_secret: vec![7; 32],
                    selected_options: vec!["A".into()],
                })),
                Modifiers::default(),
                None,
                Some(("polltype", "vote")),
            ),
            (
                Content::Disappearing(generation::Disappearing::Seconds(60)),
                Modifiers::default(),
                None,
                None,
            ),
        ];
        let (listener, mut config) = listener().await;
        let slot = Arc::new(Mutex::new(None));
        config.generation_hooks = GenerationHooks::new(Hooks(slot.clone()));
        let expected: Vec<_> = cases
            .iter()
            .map(|(_, _, edit, meta)| (*edit, *meta))
            .collect();
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.payload.device, Some(7));
            assert_eq!(peer.routing, routing);
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let preview = peer.read().await;
            assert_eq!(
                preview.child("preview").unwrap().attrs["url"],
                "https://example.com/path"
            );
            peer.result(&preview).await;
            let discovery = peer.read().await;
            assert!(discovery.child("usync").is_some());
            let list = BinaryNode::new("device-list").with_content(NodeContent::Children(vec![
                BinaryNode::new("device")
                    .attr("id", "2")
                    .attr("key-index", "1"),
            ]));
            let devices =
                BinaryNode::new("devices").with_content(NodeContent::Children(vec![list]));
            let user = BinaryNode::new("user")
                .attr("jid", "987654@lid")
                .with_content(NodeContent::Children(vec![devices]));
            let users = BinaryNode::new("list").with_content(NodeContent::Children(vec![user]));
            let usync = BinaryNode::new("usync").with_content(NodeContent::Children(vec![users]));
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &discovery.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![usync])),
            )
            .await;
            for (i, (edit, meta)) in expected.into_iter().enumerate() {
                let node = peer.read().await;
                assert_eq!(node.tag, "message", "unexpected stanza {node:?}");
                assert_eq!(node.attrs["id"], format!("SEND{i}"));
                assert_eq!(node.attrs.get("edit").map(String::as_str), edit);
                let metas: Vec<_> = node
                    .all_children()
                    .iter()
                    .filter(|n| n.tag == "meta")
                    .collect();
                if let Some((key, value)) = meta {
                    assert!(
                        metas
                            .iter()
                            .any(|n| n.attrs.get(key).is_some_and(|v| v == value))
                    );
                } else {
                    assert!(
                        !metas.iter().any(|n| n.attrs.contains_key("polltype")
                            || n.attrs.contains_key("event_type"))
                    );
                }
                let enc = node
                    .child("participants")
                    .unwrap()
                    .all_children()
                    .iter()
                    .find(|n| n.attrs["jid"] == "800:1@lid")
                    .unwrap()
                    .child("enc")
                    .unwrap();
                if meta == Some(("polltype", "vote")) {
                    assert_eq!(enc.attrs["decrypt-fail"], "hide");
                    assert!(
                        metas
                            .iter()
                            .any(|n| n.attrs.get("content_type").is_some_and(|v| v == "add_on"))
                    );
                }
                sent_tx.send(plaintext(&bob, &me, enc)).unwrap();
            }
            for (tag, expiration) in [("ephemeral", Some("604800")), ("not_ephemeral", None)] {
                let iq = peer.read().await;
                let child = iq.child(tag).unwrap();
                assert_eq!(
                    child.attrs.get("expiration").map(String::as_str),
                    expiration
                );
                peer.result(&iq).await;
            }
            let probe = peer.read().await;
            assert!(probe.child("probe").is_some());
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        slot.lock().unwrap().replace(socket.clone());
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .apply_server_props(&indexmap::IndexMap::from([(
                "10518".into(),
                "false".into(),
            )]))
            .unwrap();
        for (i, (input, modifiers, _, _)) in cases.into_iter().enumerate() {
            let full = socket
                .send_message(
                    "800:1@lid",
                    &input,
                    &modifiers,
                    SendOptions {
                        message_id: Some(format!("SEND{i}")),
                        timestamp_seconds: Some(1_700_000_000),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(sent_rx.recv().await.unwrap(), full.message.clone().unwrap());
            let effects = own::effects(&full, true).unwrap();
            let count = 1
                + usize::from(effects.mutation.is_some())
                + usize::from(effects.reaction.is_some())
                + usize::from(effects.chat.is_some());
            let mut upsert_seen = false;
            let mut mutation_seen = false;
            let mut reaction_seen = false;
            let mut chat_seen = false;
            for _ in 0..count {
                match next_own(&mut events).await {
                    Event::MessagesUpserted(upsert) => {
                        assert!(!upsert_seen);
                        upsert_seen = true;
                        assert_eq!(upsert.messages.as_slice(), std::slice::from_ref(&full));
                        assert_eq!(upsert.kind, own::UpsertKind::Append);
                        // Upstream #3615 (`emitOwnMessage`): the key names our device.
                        assert!(own_device.is_some_and(|d| d > 0));
                        assert_eq!(
                            upsert.metadata_for(0).and_then(|m| m.key_metadata.device),
                            own_device
                        );
                        let upstream = Event::MessagesUpserted(upsert.clone()).upstream().unwrap();
                        let (_, data) = upstream
                            .iter()
                            .find(|(n, _)| *n == "messages.upsert")
                            .unwrap();
                        // Still a protobufjs WebMessageInfo: its key's JSON
                        // (`MessageKey.toJSON`) has no runtime fields, `device`
                        // included, though the typed metadata names it.
                        assert!(data["messages"][0]["key"].get("device").is_none());
                        assert!(data["messages"][0]["key"].get("addressingMode").is_none());
                    }
                    Event::MessageUpdates(updates) => {
                        assert!(!mutation_seen);
                        mutation_seen = true;
                        assert_eq!(updates.len(), 1);
                        // Our own message's keys are protobufjs keys: no `device`.
                        let json = Event::MessageUpdates(updates.clone()).upstream().unwrap();
                        assert!(!serde_json::to_string(&json).unwrap().contains("\"device\""));
                        let update = &updates[0];
                        match effects.mutation.as_ref().unwrap() {
                            own::Mutation::Revoke {
                                key, original_key, ..
                            } => {
                                assert_eq!(&update.key, key);
                                assert_eq!(update.info.key.as_ref(), Some(original_key));
                                assert_eq!(
                                    update.info.message_stub_type,
                                    Some(proto::web_message_info::StubType::Revoke as i32)
                                );
                                assert_eq!(
                                    update.update_value()["message"],
                                    serde_json::Value::Null
                                );
                            }
                            own::Mutation::Edit {
                                key,
                                message,
                                timestamp,
                                ..
                            } => {
                                assert_eq!(&update.key, key);
                                assert_eq!(update.info.message.as_ref(), Some(message.as_ref()));
                                assert_eq!(
                                    update.update_value()["messageTimestamp"].as_f64(),
                                    Some(*timestamp)
                                );
                            }
                        }
                    }
                    Event::MessageReactions(updates) => {
                        assert!(!reaction_seen);
                        reaction_seen = true;
                        // The reaction's own key is our message's protobufjs key:
                        // no runtime properties, so no `device` in its JSON.
                        let expected = effects.reaction.clone().unwrap();
                        assert_eq!(expected.key_metadata, None);
                        assert_eq!(updates.as_slice(), std::slice::from_ref(&expected));
                        let json = Event::MessageReactions(updates.clone()).upstream().unwrap();
                        assert!(!serde_json::to_string(&json).unwrap().contains("\"device\""));
                    }
                    Event::ChatsUpdated(updates) => {
                        assert!(!chat_seen);
                        chat_seen = true;
                        assert_eq!(
                            updates.as_slice(),
                            std::slice::from_ref(effects.chat.as_ref().unwrap())
                        );
                    }
                    _ => panic!("unexpected own event"),
                }
            }
            assert!(upsert_seen);
            assert_eq!(mutation_seen, effects.mutation.is_some());
            assert_eq!(reaction_seen, effects.reaction.is_some());
            assert_eq!(chat_seen, effects.chat.is_some());
            assert!(
                socket
                    .message_retry_manager()
                    .unwrap()
                    .get_recent_message("800:1@lid", &format!("SEND{i}"))
                    .unwrap()
                    .is_some()
            );
        }
        for value in [
            generation::Disappearing::Enabled,
            generation::Disappearing::Disabled,
        ] {
            assert!(
                socket
                    .send_message(
                        "group@g.us",
                        &Content::Disappearing(value),
                        &Modifiers::default(),
                        SendOptions::default()
                    )
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let error = socket
            .send_message(
                "800:1@lid",
                &Content::Contacts(Box::default()),
                &Modifiers::default(),
                SendOptions::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
                None,
            )
            .await
            .unwrap();
        while let Ok(e) = events.try_recv() {
            assert!(!matches!(e, Event::MessagesUpserted(_)));
        }
        socket.close().await.unwrap();
        assert!(
            socket
                .send_message(
                    "800:1@lid",
                    &Content::text("closed"),
                    &Modifiers::default(),
                    SendOptions {
                        message_id: Some("FAIL".into()),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
        while let Ok(e) = events.try_recv() {
            assert!(!matches!(e, Event::MessagesUpserted(_)));
        }
        slot.lock().unwrap().take();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
struct FixedHooks(u8);
impl generation::ContentHooks for FixedHooks {
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![self.0; 32])
    }
}
#[tokio::test]
async fn newsletter_send_supports_generated_ids_hook_override_and_disabled_own_events() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, mut config) = listener().await;
        config.emit_own_events = false;
        config.generation_hooks = GenerationHooks::new(FixedHooks(1));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            assert_eq!(peer.payload.device, Some(7));
            assert!(peer.routing.is_none());
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for _ in 0..2 {
                let node = peer.read().await;
                assert_eq!(node.tag, "message");
                assert_eq!(node.attrs["to"], "channel@newsletter");
                let bytes = node.child_buffer("plaintext").unwrap();
                tx.send((
                    node.attrs["id"].clone(),
                    proto::Message::decode(bytes).unwrap(),
                ))
                .unwrap();
            }
            let probe = peer.read().await;
            assert!(probe.child("probe").is_some());
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut ids = vec![];
        for (override_hook, byte) in [(false, 1), (true, 2)] {
            let options = SendOptions {
                message_id: override_hook.then(String::new),
                timestamp_seconds: Some(0),
                hooks: override_hook.then(|| GenerationHooks::new(FixedHooks(2))),
                ..Default::default()
            };
            let full = socket
                .send_message(
                    "channel@newsletter",
                    &Content::text("newsletter"),
                    &Modifiers::default(),
                    options,
                )
                .await
                .unwrap()
                .unwrap();
            let (id, plain) = rx.recv().await.unwrap();
            assert_eq!(full.key.as_ref().unwrap().id.as_deref(), Some(id.as_str()));
            assert!(id.starts_with("3EB0"));
            assert_eq!(id.len(), 22);
            ids.push(id);
            assert_eq!(full.message.as_ref(), Some(&plain));
            assert_eq!(full.message_timestamp, Some(0));
            assert_eq!(
                plain.message_context_info.unwrap().message_secret,
                Some(vec![byte; 32])
            );
        }
        assert_ne!(ids[0], ids[1]);
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
                None,
            )
            .await
            .unwrap();
        while let Ok(event) = events.try_recv() {
            assert!(!matches!(
                event,
                Event::MessagesUpserted(_)
                    | Event::MessageUpdates(_)
                    | Event::MessageReactions(_)
                    | Event::ChatsUpdated(_)
            ));
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
#[derive(Clone, Default)]
struct MediaUpload {
    paths: Arc<Mutex<Vec<std::path::PathBuf>>>,
    fail: Arc<std::sync::atomic::AtomicBool>,
}
impl baileys_rs::media::MediaUploader for MediaUpload {
    fn upload_media<'a>(
        &'a self,
        path: std::path::PathBuf,
        _kind: baileys_rs::media::MediaType,
        _hash: String,
        _options: baileys_rs::media::UploadOptions,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<baileys_rs::media::UploadResponse, baileys_rs::media::Error>,
    > {
        Box::pin(async move {
            assert_eq!(std::fs::read(&path).unwrap(), (0..17u8).collect::<Vec<_>>());
            self.paths.lock().unwrap().push(path);
            if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(baileys_rs::media::Error::UploadFailed);
            }
            Ok(baileys_rs::media::UploadResponse {
                url: Some("https://media.example/file".into()),
                direct_path: Some("/media/file".into()),
                ..Default::default()
            })
        })
    }
}
#[tokio::test]
async fn send_media_prepares_newsletter_images_video_notes_and_products_before_relay() {
    timeout(Duration::from_secs(8), async {
        use baileys_rs::media;
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, mut config) = listener().await;
        config.emit_own_events = false;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for _ in 0..3 {
                let node = peer.read().await;
                assert_eq!(node.tag, "message");
                assert_eq!(node.attrs["to"], "channel@newsletter");
                tx.send(proto::Message::decode(node.child_buffer("plaintext").unwrap()).unwrap())
                    .unwrap();
            }
            let probe = peer.read().await;
            assert!(probe.child("probe").is_some());
            peer.result(&probe).await;
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let uploader = MediaUpload::default();
        let input = media::Input::bytes((0..17u8).collect::<Vec<_>>());
        let contents = [
            Content::Media(Box::new(media::Request {
                input: input.clone(),
                payload: media::Payload::Image(Box::new(proto::message::ImageMessage {
                    caption: Some("image caption".into()),
                    ..Default::default()
                })),
                video_note: false,
            })),
            Content::video_note(input.clone()),
            Content::Product {
                image: input,
                template: Box::new(proto::message::ProductMessage {
                    body: Some("product body".into()),
                    ..Default::default()
                }),
            },
        ];
        for (i, content) in contents.iter().enumerate() {
            let full = socket
                .send_message(
                    "channel@newsletter",
                    content,
                    &Modifiers {
                        mentions: vec!["300@lid".into()],
                        ..Default::default()
                    },
                    SendOptions {
                        message_id: Some(format!("MEDIA{i}")),
                        content: generation::ContentOptions {
                            media: media::PrepareOptions {
                                uploader: Some(media::UploadFunction::new(uploader.clone())),
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .unwrap();
            let wire = rx.recv().await.unwrap();
            assert_eq!(full.message.as_ref(), Some(&wire));
            match i {
                0 => {
                    let p = wire.image_message.unwrap();
                    assert_eq!(p.caption.as_deref(), Some("image caption"));
                    assert!(p.media_key.is_none());
                    assert_eq!(p.file_length, Some(17));
                    assert_eq!(p.context_info.unwrap().mentioned_jid, ["300@lid"]);
                }
                1 => {
                    assert!(wire.video_message.is_none());
                    assert_eq!(wire.ptv_message.unwrap().file_length, Some(17));
                }
                _ => {
                    let p = wire.product_message.unwrap();
                    assert_eq!(p.body.as_deref(), Some("product body"));
                    assert_eq!(
                        p.product.unwrap().product_image.unwrap().file_length,
                        Some(17)
                    );
                }
            }
        }
        uploader
            .fail
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let error = socket
            .send_message(
                "channel@newsletter",
                &contents[0],
                &Modifiers::default(),
                SendOptions {
                    content: generation::ContentOptions {
                        media: media::PrepareOptions {
                            uploader: Some(media::UploadFunction::new(uploader.clone())),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(500));
        assert!(uploader.paths.lock().unwrap().iter().all(|p| !p.exists()));
        socket
            .query(
                BinaryNode::new("iq")
                    .attr("type", "get")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("probe")])),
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
async fn own_publication_matches_complete_original_buffered_event_sequences() {
    use baileys_rs::proto_json::JsonField;
    use serde_json::{Value, json};
    fn wire(bytes: Vec<u8>) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }
    fn event_value(event: Event) -> Option<Value> {
        Some(match event {
            Event::MessagesUpserted(upsert) => {
                json!({"name":"messages.upsert","type":if upsert.kind==own::UpsertKind::Append{"append"}else{"notify"},"messages":upsert.messages.iter().map(|m|wire(m.encode_to_vec())).collect::<Vec<_>>()})
            }
            Event::ChatsUpdated(chats) => {
                json!({"name":"chats.update","updates":chats.iter().map(|c|{
                let mut value=c.to_value();
                if let Some(messages)=&c.messages {value["messages"]=json!(messages.iter().map(|m|wire(m.encode_to_vec())).collect::<Vec<_>>());}value
            }).collect::<Vec<_>>()})
            }
            Event::MessageUpdates(updates) => {
                json!({"name":"messages.update","updates":updates.iter().map(|update|{
                let value=update.update_value();let key=wire(update.key.encode_to_vec());
                if value.get("message").is_some_and(Value::is_null) {
                    json!({"key":key,"revoke":true,"stub":update.info.message_stub_type,"originalKey":update.info.key.as_ref().map(|k|wire(k.encode_to_vec()))})
                }else{json!({"key":key,"message":wire(update.info.message.as_ref().unwrap().encode_to_vec()),"timestamp":value["messageTimestamp"]})}
            }).collect::<Vec<_>>()})
            }
            Event::MessageReactions(updates) => {
                json!({"name":"messages.reaction","updates":updates.iter().map(|u|json!({"key":u.key.as_ref().map(|k|wire(k.encode_to_vec())),"reaction":wire(u.reaction.encode_to_vec())})).collect::<Vec<_>>()})
            }
            _ => return None,
        })
    }
    timeout(Duration::from_secs(10), async {
        let fixture: Value =
            serde_json::from_str(include_str!("fixtures/send_message.json")).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let auth = store(&temp);
        let (listener, config) = listener().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert_eq!(peer.read().await.tag, "ib");
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, auth.clone()).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let mut count = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["emit"] == true && c["full"].is_string())
        {
            let mut creds = auth.load_credentials().unwrap();
            creds.me.as_mut().unwrap().id = "100:7@s.whatsapp.net".into();
            creds.account_settings.unarchive_chats = case["unarchive"].as_bool().unwrap();
            auth.save_credentials(&creds).unwrap();
            let message =
                proto::WebMessageInfo::decode(hex(case["full"].as_str().unwrap()).as_slice())
                    .unwrap();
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
            // The outer scope holds each synthetic case together while the
            // automatic publication scope executes, then source flushes it.
            socket.forget_processed_messages();
            socket.buffer_events();
            socket
                .upsert_message(&envelope, own::UpsertKind::Append)
                .await
                .unwrap();
            socket.flush_events().unwrap();
            let mut actual = vec![];
            while let Ok(event) = events.try_recv() {
                if let Some(value) = event_value(event) {
                    actual.push(value);
                }
            }
            assert_eq!(
                json_numbers::canonical(&json!(actual)),
                json_numbers::canonical(&case["bufferedEvents"]),
                "{}",
                case["kind"]
            );
            count += 1;
        }
        assert!(count >= 30);
        socket.close().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
struct PreviewHooks;
impl generation::ContentHooks for PreviewHooks {
    fn link_preview(
        &self,
        url: String,
    ) -> generation::HookFuture<'_, Option<generation::LinkPreview>> {
        Box::pin(async move {
            Ok(Some(generation::LinkPreview {
                matched_text: Some(url),
                title: Some("Hook title".into()),
                ..Default::default()
            }))
        })
    }
}
#[tokio::test]
async fn built_in_link_preview_is_attempted_when_enabled_and_never_blocks_sending() {
    timeout(Duration::from_secs(10), async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let (listener, mut config) = listener().await;
        // The preview host resolves to a local port that drops every connection.
        // Previews refuse loopback addresses, so this test allows them.
        let pages = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let page_url: &'static str = format!(
            "https://preview.example.com:{}/page",
            pages.local_addr().unwrap().port()
        )
        .leak();
        config.media_http = Some(
            baileys_rs::media::HttpClient::new()
                .unwrap()
                .with_preview_address_check(|address| address.is_loopback())
                .unwrap()
                .with_preview_host("preview.example.com", [127, 0, 0, 1].into())
                .unwrap(),
        );
        config.link_previews.enabled = true;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = attempts.clone();
        let page_server = tokio::spawn(async move {
            loop {
                let (stream, _) = pages.accept().await.unwrap();
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                drop(stream);
            }
        });
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success")).await;
            assert!(peer.read().await.child("unified_session").is_some());
            for _ in 0..3 {
                let node = peer.read().await;
                let bytes = node.child_buffer("plaintext").unwrap();
                tx.send(proto::Message::decode(bytes).unwrap()).unwrap();
            }
            peer.closed().await;
        });
        let (socket, _events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        let text: &'static str = format!("See {page_url} for details").leak();
        let send = |text: &'static str, hooks: Option<GenerationHooks>| {
            let socket = socket.clone();
            async move {
                socket
                    .send_message(
                        "channel@newsletter",
                        &Content::text(text),
                        &Modifiers::default(),
                        SendOptions {
                            hooks,
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
                    .unwrap();
            }
        };
        // The page cannot be fetched: the text is sent without a preview.
        send(text, None).await;
        let sent = rx.recv().await.unwrap().extended_text_message.unwrap();
        assert_eq!(sent.text.as_deref(), Some(text));
        assert_eq!(sent.title, None);
        assert_eq!(sent.matched_text, None);
        assert!(attempts.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        // A hook that supplies a preview is used instead of fetching.
        let before = attempts.load(std::sync::atomic::Ordering::SeqCst);
        send(text, Some(GenerationHooks::new(PreviewHooks))).await;
        let sent = rx.recv().await.unwrap().extended_text_message.unwrap();
        assert_eq!(sent.title.as_deref(), Some("Hook title"));
        assert_eq!(sent.matched_text.as_deref(), Some(page_url));
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), before);
        // Text without a URL fetches nothing.
        send("no link here", None).await;
        assert_eq!(
            rx.recv()
                .await
                .unwrap()
                .extended_text_message
                .unwrap()
                .title,
            None
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), before);
        socket.close().await.unwrap();
        server.await.unwrap();
        page_server.abort();
    })
    .await
    .unwrap();
}

/// Upstream 7.2.4 (#3165, 2b634a3c): scheduling a message from the socket, its
/// ack, unscheduling and the post that shows it.
#[test]
fn scheduled_messages_are_sent_acked_unscheduled_and_posted() {
    // This test's own async block needs about 1.3 MiB of stack per poll in a
    // debug build (its prologue reserves 0x145000 bytes); the library frames
    // under it are a few KiB each. With them it passed the 2 MiB of a test
    // thread only some of the time, so it runs on its own 8 MiB thread.
    std::thread::Builder::new()
        .stack_size(8 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(scheduled_messages_body())
        })
        .unwrap()
        .join()
        .unwrap();
}
async fn scheduled_messages_body() {
    use baileys_rs::scheduled;
    // Boxed: the test future is too large for the test thread's stack.
    timeout(Duration::from_secs(15), Box::pin(async {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let creds = store.load_credentials().unwrap();
        let me = creds.me_id().unwrap().to_owned();
        let own_device = baileys_rs::jid::Jid::parse(&me).and_then(|j| j.device);
        let (_bob_store, bob, bundle) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("800:1@lid", &bundle)
            .unwrap();
        let (_, _, own_bundle) = receiver();
        direct::Repository::new(store.clone())
            .inject_session("987654:2@lid", &own_bundle)
            .unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let at = now + 3600;
        store
            .set(&[KeyMutation::put(
                "800:1@lid",
                KeyValue::Tctoken(TcToken {
                    token: vec![1],
                    timestamp: Some(now.into()),
                    sender_timestamp: Some(now),
                    ..Default::default()
                }),
            )])
            .unwrap();
        let (listener, config) = listener().await;
        let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener.accept().await.unwrap().0).await;
            peer.send(BinaryNode::new("success").attr("lid", "987654:7@lid"))
                .await;
            assert!(peer.read().await.child("unified_session").is_some());
            let discovery = peer.read().await;
            let list = BinaryNode::new("device-list").with_content(NodeContent::Children(vec![
                BinaryNode::new("device").attr("id", "2").attr("key-index", "1"),
            ]));
            let user = BinaryNode::new("user").attr("jid", "987654@lid").with_content(
                NodeContent::Children(vec![BinaryNode::new("devices")
                    .with_content(NodeContent::Children(vec![list]))]),
            );
            peer.send(
                BinaryNode::new("iq")
                    .attr("id", &discovery.attrs["id"])
                    .attr("type", "result")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("usync")
                        .with_content(NodeContent::Children(vec![BinaryNode::new("list")
                            .with_content(NodeContent::Children(vec![user]))]))])),
            )
            .await;
            let ack = |node: &BinaryNode, error: Option<&str>| {
                let mut ack = BinaryNode::new("ack")
                    .attr("id", &node.attrs["id"])
                    .attr("class", "message")
                    .attr("from", "800:1@lid");
                if let Some(error) = error {
                    ack = ack.attr("error", error);
                }
                ack
            };
            // 1: scheduled, acked. 2: refused by the chat's limit. 3: the
            // unschedule of 1 (sent without waiting). 4: scheduled, acked.
            // 5: scheduled, never acked.
            // 6: a plain send while 5 still waits.
            for answer in [Some(None), Some(Some("419")), None, Some(None), None, None] {
                // Acks of the post notifications come between.
                let node = loop {
                    let node = peer.read().await;
                    if node.tag != "ack" {
                        break node;
                    }
                };
                assert_eq!(node.tag, "message", "{}", node.to_tree_string());
                let enc = node
                    .child("participants")
                    .unwrap()
                    .all_children()
                    .iter()
                    .find(|n| n.attrs["jid"] == "800:1@lid")
                    .unwrap()
                    .child("enc")
                    .unwrap()
                    .clone();
                sent_tx
                    .send((node.clone(), plaintext(&bob, &me, &enc), enc))
                    .unwrap();
                if let Some(error) = answer {
                    peer.send(ack(&node, error)).await;
                }
            }
            peer.closed().await;
        });
        let (socket, mut events) = Socket::connect(config, store).await.unwrap();
        socket.wait_for_open(Duration::from_secs(2)).await.unwrap();
        socket
            .apply_server_props(&indexmap::IndexMap::from([(
                "10518".into(),
                "false".into(),
            )]))
            .unwrap();
        let schedule = |id: &str, at: u64| SendOptions {
            message_id: Some(id.into()),
            scheduled_timestamp: Some(at),
            ..Default::default()
        };

        // Refused before anything is sent.
        let refusals = [
            ("800:1@lid", Content::text("past"), Modifiers::default(), now - 1),
            ("800:1@lid", Content::text("zero"), Modifiers::default(), 0),
            ("status@broadcast", Content::text("status"), Modifiers::default(), at),
            ("123@newsletter", Content::text("channel"), Modifiers::default(), at),
            ("800:1@lid", Content::Delete(Default::default()), Modifiers::default(), at),
            (
                "800:1@lid",
                Content::text("edit"),
                Modifiers {
                    edit: Some(Default::default()),
                    ..Default::default()
                },
                at,
            ),
            (
                "800:1@lid",
                Content::Location(Box::default()),
                Modifiers::default(),
                at,
            ),
            ("800:1@lid", Content::text("  "), Modifiers::default(), at),
        ];
        for (jid, content, modifiers, when) in refusals {
            let error = socket
                .send_message(jid, &content, &modifiers, schedule("NO", when))
                .await
                .unwrap_err();
            assert_eq!(error.status_code(), Some(400), "{jid} {content:?}");
            if matches!(content, Content::Delete(_)) || modifiers.edit.is_some() {
                assert_eq!(
                    error.to_string(),
                    "Edits, deletes, associations and statuses cannot be scheduled"
                );
            }
        }

        // 1: a scheduled text.
        let full = socket
            .send_message("800:1@lid", &Content::text("later"), &Modifiers::default(), schedule("S1", at))
            .await
            .unwrap()
            .unwrap();
        let (node, received, enc) = sent_rx.recv().await.unwrap();
        assert_eq!(node.attrs["type"], "text");
        assert!(!enc.attrs.contains_key("mediatype"));
        let meta = node
            .all_children()
            .iter()
            .find(|n| n.tag == "meta" && n.attrs.get("type").is_some_and(|t| t == "scheduled_message"))
            .unwrap()
            .clone();
        assert_eq!(meta.attrs["st"], at.to_string());
        let key = meta.child("key").unwrap();
        let rkid = key.attrs["rkid"].clone();
        let Some(NodeContent::Bytes(reveal_key)) = &key.content else {
            panic!("no reveal key")
        };
        assert_eq!(reveal_key.len(), 32);
        // The recipient gets the conditional reveal message, which the key opens.
        let reveal = received.conditional_reveal_message.as_ref().unwrap();
        assert_eq!(reveal.reveal_key_id.as_deref(), Some(rkid.as_str()));
        assert_eq!(full.message.as_ref().unwrap(), &received);
        let inner = scheduled::decrypt(
            reveal.enc_iv.as_deref(),
            reveal.enc_payload.as_deref(),
            reveal_key,
            None,
        )
        .unwrap();
        let text = |m: &proto::Message| {
            m.conversation
                .clone()
                .or_else(|| {
                    m.extended_text_message
                        .as_ref()
                        .and_then(|e| e.text.clone())
                })
                .or_else(|| m.image_message.as_ref().and_then(|i| i.caption.clone()))
        };
        assert_eq!(text(&inner).as_deref(), Some("later"));
        // Not upstream: the key is announced, as for one scheduled from the phone.
        loop {
            if let Event::ScheduledMessage(scheduled::Notice::Key { reveal_key_id, own, timestamp, .. }) =
                events.recv().await.unwrap()
            {
                assert_eq!((reveal_key_id.as_str(), own, timestamp), (rkid.as_str(), true, at));
                break;
            }
        }

        // 2: the chat already has as many as WhatsApp allows.
        let error = socket
            .send_message("800:1@lid", &Content::text("too many"), &Modifiers::default(), schedule("S2", at))
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(scheduled::LIMIT_NACK_CODE));
        let _ = sent_rx.recv().await.unwrap();
        // Its record was dropped.
        let gone = socket
            .unschedule_message("800:1@lid", &proto::MessageKey { id: Some("S2".into()), ..Default::default() })
            .await
            .unwrap_err();
        assert_eq!(gone.status_code(), Some(404));

        // 3: unschedule 1. S1's upsert leaves the buffer first, or the buffer
        // folds the revoke into it.
        socket.flush_events().unwrap();
        socket
            .unschedule_message("800:1@lid", &proto::MessageKey { id: Some("S1".into()), ..Default::default() })
            .await
            .unwrap();
        let (node, received, _) = sent_rx.recv().await.unwrap();
        assert_eq!(node.attrs["edit"], "7");
        let meta = node
            .all_children()
            .iter()
            .find(|n| n.tag == "meta" && n.attrs.get("type").is_some_and(|t| t == "scheduled_message"))
            .unwrap()
            .clone();
        assert!(!meta.attrs.contains_key("st"));
        assert_eq!(meta.child("key").unwrap().attrs["rkid"], rkid);
        assert!(meta.child("key").unwrap().content.is_none());
        let protocol = received.protocol_message.unwrap();
        assert_eq!(
            protocol.r#type,
            Some(proto::message::protocol_message::Type::MessageUnschedule as i32)
        );
        assert_eq!(protocol.key.unwrap().id.as_deref(), Some("S1"));
        // Events wait in the buffer until the initial sync; let them out.
        socket.flush_events().unwrap();
        loop {
            // The 419 ack also marked S2 failed, as upstream; the buffer may
            // flush both updates together.
            if let Event::MessageUpdates(updates) = events.recv().await.unwrap()
                && let Some(update) = updates.iter().find(|u| u.key.id.as_deref() == Some("S1"))
            {
                let value = update.update_value();
                assert!(value["message"].is_null());
                assert_eq!(
                    value["messageStubType"],
                    proto::web_message_info::StubType::Revoke as i32
                );
                // As upstream: the key and only these two fields.
                let json = Event::MessageUpdates(vec![update.clone()]).upstream().unwrap();
                assert_eq!(json.len(), 1);
                assert_eq!(json[0].0, "messages.update");
                assert_eq!(
                    json[0].1,
                    serde_json::json!([{
                        "key": {"remoteJid": "800:1@lid", "fromMe": true, "id": "S1"},
                        "update": {"message": null, "messageStubType": 1}
                    }])
                );
                break;
            }
        }
        let again = socket
            .unschedule_message("800:1@lid", &proto::MessageKey { id: Some("S1".into()), ..Default::default() })
            .await
            .unwrap_err();
        assert_eq!(again.status_code(), Some(404));

        // 4: scheduled, then posted: revealed in messages.upsert, and no longer
        // unschedulable.
        // An image keeps its own stanza type and mediatype inside the wrapper.
        let image = proto::Message {
            image_message: Some(Box::new(proto::message::ImageMessage {
                url: Some("https://mmg.whatsapp.net/v/t62/x".into()),
                direct_path: Some("/v/t62/x".into()),
                media_key: Some(vec![5; 32]),
                mimetype: Some("image/jpeg".into()),
                caption: Some("posted".into()),
                ..Default::default()
            })),
            ..Default::default()
        };
        socket
            .send_message(
                "800:1@lid",
                &Content::PreparedMedia(Box::new(image)),
                &Modifiers::default(),
                schedule("S4", at),
            )
            .await
            .unwrap();
        let (node, received, enc) = sent_rx.recv().await.unwrap();
        assert_eq!(node.attrs["type"], "media");
        assert_eq!(enc.attrs["mediatype"], "image");
        assert!(received.conditional_reveal_message.is_some());
        let rkid = node
            .all_children()
            .iter()
            .find(|n| n.tag == "meta" && n.attrs.get("type").is_some_and(|t| t == "scheduled_message"))
            .unwrap()
            .child("key")
            .unwrap()
            .attrs["rkid"]
            .clone();
        socket
            .handle_notification(
                &BinaryNode::new("notification")
                    .attr("from", "s.whatsapp.net")
                    .attr("type", "mex")
                    .attr("id", "post")
                    .attr("t", "1700000000")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("update")
                        .attr("op_name", "NotificationScheduledMessagePost")
                        .with_content(NodeContent::Bytes(
                            serde_json::json!({"data": {"xwa2_notify_scheduled_message_post": {"rkid": rkid, "status": "SUCCESS"}}})
                                .to_string()
                                .into_bytes(),
                        ))])),
            )
            .await
            .unwrap();
        socket.flush_events().unwrap();
        loop {
            if let Event::MessagesUpserted(upsert) = events.recv().await.unwrap()
                && let Some(index) = upsert.messages.iter().position(|m| {
                    m.key.as_ref().and_then(|k| k.id.as_deref()) == Some("S4")
                        && m.message.as_ref().is_some_and(|m| text(m).is_some())
                })
            {
                let message = &upsert.messages[index];
                assert_eq!(text(message.message.as_ref().unwrap()).as_deref(), Some("posted"));
                assert_eq!(message.key.as_ref().unwrap().from_me, Some(true));
                // Upstream #3615: the key names the device that scheduled it.
                assert!(own_device.is_some_and(|d| d > 0));
                assert_eq!(upsert.metadata_for(index).and_then(|m| m.key_metadata.device), own_device);
                // Its pending key is a plain object (messages-send.ts:2935),
                // so the device shows in its JSON too.
                let json = Event::MessagesUpserted(upsert.clone()).upstream().unwrap();
                let (_, data) = json.iter().find(|(n, _)| *n == "messages.upsert").unwrap();
                assert_eq!(data["messages"][index]["key"]["device"], serde_json::json!(own_device));
                break;
            }
        }
        let posted = socket
            .unschedule_message("800:1@lid", &proto::MessageKey { id: Some("S4".into()), ..Default::default() })
            .await
            .unwrap_err();
        assert_eq!(posted.status_code(), Some(404));
        // The post dropped the sent record too, not only the pending message.
        assert!(matches!(
            posted,
            baileys_rs::socket::Error::Scheduled(scheduled::SendError::NotFound)
        ));

        // 5: no ack within the query timeout: 408, but the record and the key
        // stay, so a later post still shows it.
        let waiting = tokio::spawn({
            let socket = socket.clone();
            async move {
                socket
                    .send_message(
                        "800:1@lid",
                        &Content::text("unacked"),
                        &Modifiers::default(),
                        SendOptions {
                            message_id: Some("S5".into()),
                            scheduled_timestamp: Some(at),
                            ..Default::default()
                        },
                    )
                    .await
            }
        });
        let (node, _, _) = sent_rx.recv().await.unwrap();
        // Other sends don't wait for that ack.
        socket
            .send_message(
                "800:1@lid",
                &Content::text("meanwhile"),
                &Modifiers::default(),
                SendOptions {
                    message_id: Some("S6".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(!waiting.is_finished());
        let (plain, _, _) = sent_rx.recv().await.unwrap();
        assert_eq!(plain.attrs["id"], "S6");
        let error = waiting.await.unwrap().unwrap_err();
        assert_eq!(error.status_code(), Some(408));
        let rkid = node
            .all_children()
            .iter()
            .find(|n| n.tag == "meta" && n.attrs.get("type").is_some_and(|t| t == "scheduled_message"))
            .unwrap()
            .child("key")
            .unwrap()
            .attrs["rkid"]
            .clone();
        loop {
            if let Event::ScheduledMessage(scheduled::Notice::Key { reveal_key_id, own, .. }) =
                events.recv().await.unwrap()
                && reveal_key_id == rkid
            {
                assert!(own);
                break;
            }
        }
        socket
            .handle_notification(
                &BinaryNode::new("notification")
                    .attr("from", "s.whatsapp.net")
                    .attr("type", "mex")
                    .attr("id", "post5")
                    .attr("t", "1700000000")
                    .with_content(NodeContent::Children(vec![BinaryNode::new("update")
                        .attr("op_name", "NotificationScheduledMessagePost")
                        .with_content(NodeContent::Bytes(
                            serde_json::json!({"data": {"xwa2_notify_scheduled_message_post": {"rkid": rkid, "status": "SUCCESS"}}})
                                .to_string()
                                .into_bytes(),
                        ))])),
            )
            .await
            .unwrap();
        socket.flush_events().unwrap();
        loop {
            if let Event::MessagesUpserted(upsert) = events.recv().await.unwrap()
                && let Some(message) = upsert.messages.iter().find(|m| {
                    m.key.as_ref().and_then(|k| k.id.as_deref()) == Some("S5")
                        && m.message.as_ref().is_some_and(|m| text(m).is_some())
                })
            {
                assert_eq!(text(message.message.as_ref().unwrap()).as_deref(), Some("unacked"));
                break;
            }
        }
        socket.close().await.unwrap();
        server.await.unwrap();
    }))
    .await
    .unwrap();
}
